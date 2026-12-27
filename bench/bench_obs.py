"""可观测与降本实验（对运行中的 API 发请求，统计 source / tokens / 成本 / 耗时）。

用法（在 Windows 本机或 VM 上都可以，只要 API 能访问）：
    python bench_obs.py                              # 默认打 192.168.164.128:8123（被测 API 地址）
    python bench_obs.py --base http://127.0.0.1:8123
    python bench_obs.py --overhead                   # 额外跑「埋点开销」进程内对比（本机需能 import app.py）

做 4 个降本实验 + 1 张消融表：
    ① 缓存：同一新问题 1 冷 + 5 热（不同 request_id）→ 命中率、省下的 token / 成本
    ② 规则短路：8 条 FAQ 变体 + 4 条真问题 → 短路率、0 token 占比
    ③ 上下文裁剪：6 轮历史下 trim=False vs True（真实模型才有意义，sim 模式 in_tokens 固定）
    ④ 输出约束：concise=False vs True → 输出 token 与字数
    ⑤ 消融表：base / trim / concise / trim+concise 四组 × 2 题

注意：同一 question 会命中 Redis 缓存，所以每个实验臂都故意加不同的尾缀，避免互相串味。
每个实验前后读 /v1/cost 取差值，确保数字是本次实验真实产生的（不是历史累计）。
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

import httpx

HERE = Path(__file__).resolve().parent
OUT_TXT = HERE / "obs_out.txt"
OUT_JSON = HERE / "obs_cost.json"

HISTORY = [
    "第一轮：上周集团平均上报率 92%",
    "第二轮：本周一 18 个单位都已提交",
    "第三轮：本周平均 88.4%，缺报 2 家",
    "第四轮：最低的是运维中心 71%",
    "第五轮：口径按「应报未报」统计，截止周五 18 点",
    "第六轮：补报需要走数据管理部审批",
]


def cost_from_tokens(in_tok: int, out_tok: int) -> int:
    """与 obs.PRICES 一致：输入 0.5 / 输出 2.0 元每百万 → μ元。"""
    return int(round(in_tok * 0.5 + out_tok * 2.0))


class Client:
    def __init__(self, base: str, timeout: float = 120.0):
        self.c = httpx.Client(base_url=base, timeout=timeout)
        self.tokens: dict[str, str] = {}
        self.user_idx = 0
        self.users = [f"bench{chr(ord('a') + i)}" for i in range(6)]

    def token(self, user: str) -> str:
        if user not in self.tokens:
            r = self.c.post("/v1/auth/token", json={"user": user, "ttl_seconds": 3600})
            r.raise_for_status()
            self.tokens[user] = r.json()["token"]
        return self.tokens[user]

    def next_user(self) -> str:
        u = self.users[self.user_idx % len(self.users)]
        self.user_idx += 1
        return u

    def ask(self, question: str, rid: str, user: str | None = None, history=None, trim=False, concise=False,
            no_cache: bool = False) -> dict:
        user = user or self.next_user()
        body: dict = {"question": question, "request_id": rid, "trim": trim, "concise": concise,
                      "no_cache": no_cache}
        if history:
            body["history"] = history
        for attempt in range(4):
            r = self.c.post("/v1/ask", json=body, headers={"Authorization": "Bearer " + self.token(user)})
            if r.status_code == 429:
                wait = float(r.headers.get("Retry-After", "3"))
                time.sleep(min(wait, 12))
                continue
            r.raise_for_status()
            d = r.json()
            d["_user"] = user
            return d
        raise RuntimeError(f"连续 429：{question[:30]}")

    def cost(self) -> dict:
        r = self.c.get("/v1/cost")
        r.raise_for_status()
        return r.json()["totals"]

    def ttask(self, question: str, rid: str) -> dict:
        user = self.next_user()
        r = self.c.post("/v1/tasks", json={"question": question, "request_id": rid},
                        headers={"Authorization": "Bearer " + self.token(user)})
        r.raise_for_status()
        d = r.json()
        for _ in range(80):
            time.sleep(0.4)
            g = self.c.get(f"/v1/tasks/{d['task_id']}", headers={"Authorization": "Bearer " + self.token(user)}).json()
            if g.get("status") in ("done", "failed"):
                return g
        return {"status": "timeout"}


def delta(before: dict, after: dict, keys: list[str]) -> dict:
    return {k: (after.get(k) or 0) - (before.get(k) or 0) for k in keys}


def run(base: str, overhead: bool) -> int:
    cli = Client(base)
    lines: list[str] = []
    records: dict = {"base": base, "ts": time.strftime("%Y-%m-%d %H:%M:%S"), "experiments": {}}

    def out(s: str = "") -> None:
        print(s)
        lines.append(s)

    health = cli.c.get("/health").json()
    cost0 = cli.cost()
    out("=" * 78)
    out("可观测与降本实测")
    out(f"时间 {records['ts']} · 服务 {base}")
    out(f"health: model={health.get('model')} llm_mode={health.get('llm_mode')} redis={health.get('redis')} "
        f"workers={health.get('workers')} queue_max={health.get('queue_max')}")
    out(f"起始累计：requests={cost0['requests']} llm_calls={cost0['llm_calls']} micro={cost0['micro']} "
        f"obs_enabled={cli.c.get('/v1/cost').json().get('obs_enabled')}")
    stamp = str(int(time.time()))[-6:]
    KEYS = ["requests", "llm_calls", "tokens_in", "tokens_out", "micro", "cache_hits", "cache_misses", "shortcircuits"]

    # ---------------- ① 缓存
    out()
    out("① 缓存降本：同一新问题 1 冷 + 5 热（不同 request_id，同用户同公共题）")
    q_cache = f"本周集团平均漏洞上报率是多少？（缓存实测 {stamp}）"
    user = "benchcache"
    b = cli.cost()
    r_cold = cli.ask(q_cache, f"cache-cold-{stamp}", user=user)
    warm = [cli.ask(q_cache, f"cache-warm{i}-{stamp}", user=user) for i in range(5)]
    a = cli.cost()
    dc = delta(b, a, KEYS)
    cold_micro = cost_from_tokens(r_cold.get("in_tokens", 0), r_cold.get("out_tokens", 0))
    counterfactual = cold_micro * 6
    saved = counterfactual - dc["micro"] if counterfactual else 0
    hit_rate = sum(1 for w in warm if w.get("source") == "cache") / 6
    out(f"  冷问：source={r_cold['source']} in={r_cold.get('in_tokens')} out={r_cold.get('out_tokens')} "
        f"tokens={r_cold['tokens']} {r_cold['ms']} ms")
    out(f"  热问：sources={[w['source'] for w in warm]} tokens={[w['tokens'] for w in warm]} "
        f"ms={[w['ms'] for w in warm]}")
    out(f"  6 次总成本 {dc['micro']} μ元；若 6 次都走模型 ≈ {counterfactual} μ元 → 省 {saved} μ元"
        f"（{(saved / counterfactual * 100) if counterfactual else 0:.1f}%），命中率 {hit_rate:.0%}")
    records["experiments"]["cache"] = {
        "cold": {k: r_cold.get(k) for k in ("source", "tokens", "in_tokens", "out_tokens", "ms")},
        "warm_ms": [w["ms"] for w in warm], "warm_sources": [w["source"] for w in warm],
        "delta": dc, "cold_micro": cold_micro, "counterfactual_micro": counterfactual,
        "saved_micro": saved, "hit_rate": hit_rate,
    }

    # ---------------- ② 规则短路
    out()
    out("② 规则短路：8 条 FAQ 变体 + 4 条真问题（混合问）")
    faqs = ["你好", "您好，在吗", "你是谁", "你能做什么", "怎么上报", "如何上报数据", "上报流程是什么", "客服找谁"]
    reals = [f"本周漏洞上报率 {stamp}", f"解释应报未报口径 {stamp}", f"列出缺报单位 {stamp}", f"生成周简报 {stamp}"]
    b = cli.cost()
    faq_res = [cli.ask(q + f"（短路实测 {stamp}）" if len(q) < 6 else q, f"faq-{i}-{stamp}") for i, q in enumerate(faqs)]
    real_res = [cli.ask(q, f"real-{i}-{stamp}") for i, q in enumerate(reals)]
    a = cli.cost()
    ds = delta(b, a, KEYS)
    n_sc = sum(1 for r in faq_res if r["source"] == "shortcircuit")
    avg_real_micro = (ds["micro"] / max(1, ds["llm_calls"]))
    out(f"  8 条 FAQ 命中短路 {n_sc}/8；4 条真问题都走了模型：{[r['source'] for r in real_res]}")
    out(f"  增量：requests={ds['requests']}（含 /v1/auth/token 等 HTTP 调用） llm_calls={ds['llm_calls']} "
        f"shortcircuits={ds['shortcircuits']} micro={ds['micro']}；若 FAQ 也走模型，按平均单次 "
        f"{avg_real_micro:.0f} μ元 估 ≈ 多花 {n_sc * avg_real_micro:.0f} μ元")
    records["experiments"]["shortcircuit"] = {
        "faq_hits": n_sc, "faq_total": 8, "faq_sources": [r["source"] for r in faq_res],
        "real_sources": [r["source"] for r in real_res], "delta": ds,
        "avg_micro_per_llm_call": round(avg_real_micro, 1),
        "est_saved_micro": round(n_sc * avg_real_micro, 1),
    }

    # ---------------- ③ 上下文裁剪
    out()
    out("③ 上下文裁剪：6 轮历史，trim=False vs True（各 3 次，同一问题 + no_cache，控制变量）")
    trim_false, trim_true = [], []
    for i in range(3):
        r0 = cli.ask("结合上文，运维中心上报率低的原因是什么？", f"trimF-{i}-{stamp}",
                     history=HISTORY, trim=False, no_cache=True)
        trim_false.append(r0)
        r1 = cli.ask("结合上文，运维中心上报率低的原因是什么？", f"trimT-{i}-{stamp}",
                     history=HISTORY, trim=True, no_cache=True)
        trim_true.append(r1)
    in_f = sum(r.get("in_tokens", 0) for r in trim_false)
    in_t = sum(r.get("in_tokens", 0) for r in trim_true)
    out(f"  不裁剪：in_tokens={[r.get('in_tokens') for r in trim_false]} 合计 {in_f}")
    out(f"  裁剪：  in_tokens={[r.get('in_tokens') for r in trim_true]} 合计 {in_t} → "
        f"输入省 {(1 - in_t / in_f) * 100 if in_f else 0:.1f}%（{'真实模型才有区分度' if health.get('llm_mode')=='sim' else '真实模型'}）")
    records["experiments"]["trim"] = {
        "in_tokens_false": [r.get("in_tokens") for r in trim_false],
        "in_tokens_true": [r.get("in_tokens") for r in trim_true],
        "sum_in_false": in_f, "sum_in_true": in_t,
        "saved_ratio": round(1 - in_t / in_f, 4) if in_f else None,
    }

    # ---------------- ④ 输出约束
    out()
    out("④ 输出约束：concise=False vs True（各 2 次，同一问题 + no_cache）")
    c_false, c_true = [], []
    for i in range(2):
        c_false.append(cli.ask("给我一份本周漏洞上报情况的口头简报，要具体数字。",
                               f"conF-{i}-{stamp}", concise=False, no_cache=True))
        c_true.append(cli.ask("给我一份本周漏洞上报情况的口头简报，要具体数字。",
                              f"conT-{i}-{stamp}", concise=True, no_cache=True))
    out_f = sum(r.get("out_tokens", 0) for r in c_false)
    out_t = sum(r.get("out_tokens", 0) for r in c_true)
    len_f = sum(len(r.get("answer", "")) for r in c_false)
    len_t = sum(len(r.get("answer", "")) for r in c_true)
    out(f"  不约束：out_tokens={[r.get('out_tokens') for r in c_false]} 合计 {out_f}，字数 {len_f}")
    out(f"  约束：  out_tokens={[r.get('out_tokens') for r in c_true]} 合计 {out_t}，字数 {len_t} → "
        f"输出省 {(1 - out_t / out_f) * 100 if out_f else 0:.1f}%")
    records["experiments"]["concise"] = {
        "out_tokens_false": [r.get("out_tokens") for r in c_false],
        "out_tokens_true": [r.get("out_tokens") for r in c_true],
        "chars_false": [len(r.get("answer", "")) for r in c_false],
        "chars_true": [len(r.get("answer", "")) for r in c_true],
        "sum_out_false": out_f, "sum_out_true": out_t,
        "saved_ratio": round(1 - out_t / out_f, 4) if out_f else None,
    }

    # ---------------- ⑤ 消融表
    out()
    out("⑤ 消融表：base / trim / concise / trim+concise（每组 2 题 × no_cache，同一问题集，平均入 / 出 token 与成本）")
    out(f"  {'配置':<16}{'入tokens':>9}{'出tokens':>9}{'总tokens':>9}{'成本μ元':>9}{'平均字数':>9}{'平均ms':>9}")
    ablate: dict = {}
    qs = ["结合上文说明本周上报率下降的主因", "结合上文给出下周的补报建议"]
    for name, trim, concise in (("base", False, False), ("trim", True, False),
                                ("concise", False, True), ("trim+concise", True, True)):
        rs = []
        for i, q in enumerate(qs):
            rs.append(cli.ask(q, f"abl-{name}-{i}-{stamp}",
                              history=HISTORY, trim=trim, concise=concise, no_cache=True))
        ti = sum(r.get("in_tokens", 0) for r in rs)
        to = sum(r.get("out_tokens", 0) for r in rs)
        mc = sum(cost_from_tokens(r.get("in_tokens", 0), r.get("out_tokens", 0)) for r in rs)
        ch = sum(len(r.get("answer", "")) for r in rs) / max(1, len(rs))
        ms = sum(r["ms"] for r in rs) / max(1, len(rs))
        out(f"  {name:<16}{ti:>9}{to:>9}{ti + to:>9}{mc:>9}{ch:>9.0f}{ms:>9.0f}")
        ablate[name] = {"in": ti, "out": to, "total": ti + to, "micro": mc, "avg_chars": round(ch, 1),
                        "avg_ms": round(ms, 1)}
    records["experiments"]["ablation"] = ablate

    # ---------------- ⑥ 异步任务 trace
    out()
    out("⑥ 异步任务 + trace：提交 1 个 /v1/tasks，读 trace 看 Span 树")
    b = cli.cost()
    g = cli.ttask(f"生成本周漏洞周报（实测 {stamp}）", f"task-{stamp}")
    a = cli.cost()
    dt = delta(b, a, KEYS)
    tid = g.get("trace_id", "")
    tr = cli.c.get(f"/v1/traces/{tid}").json() if tid else {"spans": []}
    names = {s["name"]: s for s in tr.get("spans", [])}
    out(f"  任务 status={g.get('status')} tokens={g.get('tokens')} trace={tid}")
    out(f"  Span：{[s['name'] + ' ' + str(round(s['duration_ms'])) + 'ms' for s in tr.get('spans', [])]}")
    out(f"  增量：requests={dt['requests']} llm_calls={dt['llm_calls']} micro={dt['micro']}"
        f"（任务 2 次模型调用 = plan + answer）")
    records["experiments"]["task"] = {
        "status": g.get("status"), "tokens": g.get("tokens"), "trace_id": tid,
        "span_names": [s["name"] for s in tr.get("spans", [])],
        "span_durations_ms": [s.get("duration_ms") for s in tr.get("spans", [])],
        "trace_tree_ok": len(tr.get("spans", [])) >= 4,
        "delta": dt,
    }

    # ---------------- 汇总
    cost1 = cli.cost()
    out()
    out("=" * 78)
    out(f"实测结束累计（服务启动以来）：requests={cost1['requests']} llm_calls={cost1['llm_calls']} "
        f"tokens_in={cost1['tokens_in']} tokens_out={cost1['tokens_out']} micro={cost1['micro']}"
        f"（¥{cost1['yuan']:.6f}）")
    out(f"缓存 命中/未命中 {cost1['cache_hits']}/{cost1['cache_misses']}（{cost1['hit_rate']}） · "
        f"短路 {cost1['shortcircuits']} · 任务 done/submitted {cost1['tasks_done']}/{cost1['tasks_submitted']}")
    lat = cli.c.get("/v1/cost").json().get("latency", {})
    out(f"延迟 P50/P95/P99：HTTP {lat.get('http', {}).get('p50')}/{lat.get('http', {}).get('p95')}/{lat.get('http', {}).get('p99')} ms，"
        f"模型 {lat.get('llm', {}).get('p50')}/{lat.get('llm', {}).get('p95')}/{lat.get('llm', {}).get('p99')} ms")
    records["summary"] = {"cost_after": cost1, "latency": lat}

    # ---------------- 可选：埋点开销（进程内对比）
    if overhead:
        out()
        out("⑦ 埋点开销（进程内 TestClient：sim 模式、延迟 0，OBS_ENABLED 关 vs 开，各 40 次冷问）")
        try:
            ov = measure_obs_overhead()
            out(f"  OBS 关：平均 {ov['off_avg_ms']:.2f} ms / 请求（P50 {ov['off_p50']:.2f}）")
            out(f"  OBS 开：平均 {ov['on_avg_ms']:.2f} ms / 请求（P50 {ov['on_p50']:.2f}）")
            out(f"  额外开销：+{ov['delta_ms']:.2f} ms / 请求（{(ov['delta_ms'] / max(ov['off_avg_ms'], 0.01)) * 100:.1f}%）")
            records["experiments"]["obs_overhead"] = ov
        except Exception as e:  # noqa: BLE001
            out(f"  跳过（本机跑需要能 import app.py + fastapi/httpx）：{type(e).__name__}: {e}")

    OUT_TXT.write_text("\n".join(lines) + "\n", encoding="utf-8")
    OUT_JSON.write_text(json.dumps(records, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n已写入 {OUT_TXT.name} / {OUT_JSON.name}")
    return 0


def measure_obs_overhead() -> dict:
    """在本机进程内跑：关/开 OBS 各 40 次（不同问题避免缓存），比较客户端感知耗时。"""
    code_dir = HERE.parent / "services" / "api"
    sys.path.insert(0, str(code_dir))
    here = str(HERE)
    if here not in sys.path:
        sys.path.insert(0, here)
    os.environ.setdefault("OBS_DATA_DIR", str(HERE / "data_local"))
    os.environ.setdefault("OBS_UI_DIR", str(code_dir / "ui"))
    import tempfile

    os.environ["OBS_DATA_DIR"] = tempfile.mkdtemp(prefix="obs_ov_")
    from fastapi.testclient import TestClient  # 需要 httpx

    import app as A

    s = A.Settings(sim_latency=0.0, sim_task_step=0.0, rate_limit=100000, cache_ttl=1)
    stats = {}
    with TestClient(A.create_app(s)) as c:
        token = c.post("/v1/auth/token", json={"user": "ov", "ttl_seconds": 3600}).json()["token"]
        H = {"Authorization": "Bearer " + token}
        for mode in ("off", "on"):
            os.environ["OBS_ENABLED"] = "1" if mode == "on" else "0"
            tss = []
            for i in range(40):
                q = f"埋点开销测试 {mode} #{i}"
                t0 = time.perf_counter()
                r = c.post("/v1/ask", json={"question": q, "request_id": f"ov-{mode}-{i}"}, headers=H)
                tss.append((time.perf_counter() - t0) * 1000)
                assert r.status_code == 200, r.text
            tss.sort()
            stats[mode] = {"avg": sum(tss) / len(tss), "p50": tss[len(tss) // 2]}
    return {
        "off_avg_ms": round(stats["off"]["avg"], 3), "off_p50": round(stats["off"]["p50"], 3),
        "on_avg_ms": round(stats["on"]["avg"], 3), "on_p50": round(stats["on"]["p50"], 3),
        "delta_ms": round(stats["on"]["avg"] - stats["off"]["avg"], 3),
        "n": 40,
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://192.168.164.128:8123")
    ap.add_argument("--overhead", action="store_true", help="额外跑进程内埋点开销对比（需本机可 import app.py）")
    args = ap.parse_args()
    return run(args.base.rstrip("/"), args.overhead)


if __name__ == "__main__":
    raise SystemExit(main())
