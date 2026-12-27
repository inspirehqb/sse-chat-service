"""API 实测驱动（起真 uvicorn、真 HTTP，7 段）：

  【1】JWT 鉴权：签发 / 有效 / 无 token / 篡改 / 过期
  【2】请求 ID + 幂等：同 request_id 5 次只执行 1 次；X-Request-ID 回显与自动生成
  【3】Redis 缓存：公共题跨用户共享（命中率）、个人题按用户隔离（不串数据）、TTL
  【4】限流：按用户固定窗口，超限 429 + Retry-After；别的用户不受影响
  【5】长任务队列：asyncio.Queue + worker 池（12 任务 × 3 vs 12 workers；队列满 503；幂等提交）
  【6】100 并发压测：热缓存 / 冷缓存（模型并发上限 10）/ 冷缓存（不限并发）三场景
  【7】真实 deepseek-flash 端到端（少量调用）：问/缓存命中/个人题/长任务

输出写到终端（重定向成 out_api.txt）与 summary_api.json。
运行：
    cd bench
    PYTHONIOENCODING=utf-8 python bench_api.py > out_api.txt 2>&1
"""

from __future__ import annotations

import asyncio
import json
import math
import os
import platform
import socket
import subprocess
import sys
import time
from dataclasses import asdict
from pathlib import Path

import fakeredis
import fastapi
import httpx
import jwt
import redis
import uvicorn

API_DIR = Path(__file__).resolve().parents[1] / "services" / "api"
if str(API_DIR) not in sys.path:
    sys.path.insert(0, str(API_DIR))

from app import MODEL, Settings  # noqa: E402

HERE = Path(__file__).resolve().parent
SUMMARY: dict = {}


# ------------------------------------------------------------------ 工具
def pct(arr: list[float], q: float) -> float:
    if not arr:
        return 0.0
    a = sorted(arr)
    k = math.ceil(q / 100 * len(a)) - 1
    return a[max(0, min(k, len(a) - 1))]


def _free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


class Server:
    """一个可独立配置的「服务端环境」：mini_redis（真 TCP）+ uvicorn（独立进程），客户端走真 HTTP。"""

    def __init__(self, label: str = "", use_redis: bool = True, **kw):
        self.label = label
        self.use_redis = use_redis
        self.settings = Settings(**kw)
        self.port = 0
        self.proc: subprocess.Popen | None = None
        self.redis_port = 0
        self.redis_proc: subprocess.Popen | None = None
        self.client: httpx.AsyncClient | None = None

    async def __aenter__(self) -> "Server":
        env = dict(os.environ, API_SETTINGS=json.dumps(asdict(self.settings)), PYTHONIOENCODING="utf-8")
        if self.use_redis:
            # 每个 Server 起一个自己的 mini_redis（真 RESP/TCP），天然隔离
            self.redis_port = _free_port()
            self.redis_proc = subprocess.Popen(
                [sys.executable, "mini_redis.py", "--port", str(self.redis_port)],
                env=env, cwd=str(API_DIR), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            for _ in range(100):
                try:
                    with socket.create_connection(("127.0.0.1", self.redis_port), timeout=0.2):
                        break
                except OSError:
                    await asyncio.sleep(0.03)
            env["REDIS_URL"] = f"redis://127.0.0.1:{self.redis_port}/0"
        else:
            env.pop("REDIS_URL", None)

        self.port = _free_port()
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "serve:app", "--host", "127.0.0.1", "--port", str(self.port), "--log-level", "error"],
            env=env, cwd=str(API_DIR), stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
        )
        self.client = httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{self.port}", timeout=120.0,
            limits=httpx.Limits(max_connections=256, max_keepalive_connections=256),
        )
        for _ in range(200):
            try:
                r = await self.client.get("/health")
                if r.status_code == 200:
                    return self
            except Exception:
                pass
            await asyncio.sleep(0.05)
        err = self.proc.stderr.read().decode("utf-8", errors="replace") if self.proc.stderr else ""
        raise RuntimeError(f"服务没起来（{self.label}）：{err[:500]}")

    async def __aexit__(self, *exc):
        if self.client:
            await self.client.aclose()
        for p in (self.proc, self.redis_proc):
            if p:
                p.terminate()
                try:
                    p.wait(timeout=5)
                except Exception:
                    p.kill()


async def token_of(client: httpx.AsyncClient, user: str, ttl: int = 600) -> str:
    r = await client.post("/v1/auth/token", json={"user": user, "ttl_seconds": ttl})
    r.raise_for_status()
    return r.json()["token"]


def auth(tok: str) -> dict:
    return {"Authorization": f"Bearer {tok}"}


async def stats(client: httpx.AsyncClient) -> dict:
    r = await client.get("/v1/stats")
    return r.json()


async def ask(client: httpx.AsyncClient, tok: str, question: str, rid: str | None = None, headers: dict | None = None):
    h = auth(tok)
    if headers:
        h.update(headers)
    body = {"question": question}
    if rid:
        body["request_id"] = rid
    t0 = time.perf_counter()
    r = await client.post("/v1/ask", json=body, headers=h)
    dt = (time.perf_counter() - t0) * 1000
    try:
        data = r.json()
    except Exception:
        data = {"raw": r.text[:200]}
    return r, data, dt


# ------------------------------------------------------------------ 段 1
async def sec1_jwt() -> None:
    print("\n" + "=" * 78)
    print("【1】JWT 鉴权：签发 → 有效 → 401 各种情况")
    print("=" * 78)
    async with Server("jwt", rate_limit=1000) as s:
        c = s.client
        health = (await c.get("/health")).json()
        print(f"health: model={health['model']} llm_mode={health['llm_mode']} redis={health['redis']}")
        tok = await token_of(c, "alice", 600)
        payload = jwt.decode(tok, options={"verify_signature": False})
        print(f"签发 alice 的 token: 段数={len(tok.split('.'))} sub={payload['sub']} iat={payload['iat']} exp={payload['exp']} (HS256, 有效 {payload['exp'] - payload['iat']}s)")

        r, data, _ = await ask(c, tok, "CVE-2024-10012 的危害等级是什么？", "jwt-1")
        print(f"带合法 token → {r.status_code} user={data.get('user')} source={data.get('source')} answer[:24]={str(data.get('answer'))[:24]}")

        r0 = await c.post("/v1/ask", json={"question": "hi"})
        print(f"不带 Authorization → {r0.status_code} detail={r0.json().get('detail')}")
        r1 = await c.post("/v1/ask", json={"question": "hi"}, headers={"Authorization": "Bearer not.a.jwt"})
        print(f"乱写的 token       → {r1.status_code} detail={r1.json().get('detail')}")
        bad = tok[:-3] + ("AAA" if not tok.endswith("AAA") else "BBB")
        r2 = await c.post("/v1/ask", json={"question": "hi"}, headers={"Authorization": f"Bearer {bad}"})
        print(f"篡改签名           → {r2.status_code} detail={r2.json().get('detail')}")
        exp_tok = await token_of(c, "alice", -30)
        r3 = await c.post("/v1/ask", json={"question": "hi"}, headers=auth(exp_tok))
        print(f"过期 token(ttl=-30) → {r3.status_code} detail={r3.json().get('detail')}")
        SUMMARY["sec1"] = {"valid": r.status_code, "no_token": r0.status_code, "bad": r1.status_code,
                           "tampered": r2.status_code, "expired": r3.status_code}


# ------------------------------------------------------------------ 段 2
async def sec2_idem() -> None:
    print("\n" + "=" * 78)
    print("【2】请求 ID + 幂等：同 (user, request_id) 只执行一次")
    print("=" * 78)
    async with Server("idem", rate_limit=1000, cache_ttl=300) as s:
        c = s.client
        tok = await token_of(c, "alice")
        q = "CVE-2024-10012 的危害等级是什么？"
        before = await stats(c)
        print("同一 request_id=req-fixed-1 连发 5 次：")
        rows = []
        for i in range(5):
            r, d, dt = await ask(c, tok, q, "req-fixed-1")
            rows.append((r.status_code, d.get("source"), d.get("replayed"), r.headers.get("X-Request-ID"), round(dt, 1)))
            print(f"  第{i + 1}次: {r.status_code} source={d.get('source'):<5} replayed={str(d.get('replayed')):<5} X-Request-ID={r.headers.get('X-Request-ID')} {dt:.1f}ms")
        mid = await stats(c)
        print(f"  统计：llm_calls {before['llm_calls']}→{mid['llm_calls']}（+{mid['llm_calls'] - before['llm_calls']}）, "
              f"idem_replays +{mid['idem_replays'] - before['idem_replays']}, cache_hits +{mid['cache_hits'] - before['cache_hits']}")

        r, d, _ = await ask(c, tok, q, "req-other-2")
        after = await stats(c)
        print(f"换 request_id=req-other-2 → {r.status_code} source={d.get('source')} replayed={d.get('replayed')} "
              f"（llm_calls 仍 {after['llm_calls']}，命中缓存）")

        r, d, _ = await ask(c, tok, "CVE-2024-10014 的 CVSS 评分是多少？", None, {"X-Request-ID": "client-abc-123"})
        print(f"客户端自带 X-Request-ID=client-abc-123 → 响应头回显 {r.headers.get('X-Request-ID')}，request_id={d.get('request_id')}")
        r, d, _ = await ask(c, tok, "CVE-2024-12345 的危害等级是什么？", None)
        gen = r.headers.get("X-Request-ID")
        print(f"客户端不传 → 服务端自动生成 X-Request-ID={gen}（12 位），request_id={d.get('request_id')}")

        r, d, _ = await ask(c, tok, q, "req-fixed-1")
        print(f"不同用户同 request_id：bob 发 req-fixed-1 → ", end="")
        tok_b = await token_of(c, "bob")
        rb, db, _ = await ask(c, tok_b, q, "req-fixed-1")
        print(f"{rb.status_code} user={db.get('user')} replayed={db.get('replayed')}（幂等键带 user，不串）")
        SUMMARY["sec2"] = {"llm_calls_delta_first5": mid["llm_calls"] - before["llm_calls"],
                           "replays": mid["idem_replays"] - before["idem_replays"], "auto_rid": gen}


# ------------------------------------------------------------------ 段 3
async def sec3_cache() -> None:
    print("\n" + "=" * 78)
    print("【3】Redis 缓存：公共题共享 / 个人题按用户隔离 / TTL")
    print("=" * 78)
    async with Server("cache", rate_limit=1000, cache_ttl=300) as s:
        c = s.client
        alice = await token_of(c, "alice")
        bob = await token_of(c, "bob")
        q = "CVE-2024-10014 的 CVSS 评分是多少？"
        print("公共题 alice / bob 交替共 10 次（每次不同 request_id）：")
        srcs = []
        answers = []
        for i in range(10):
            who, tok = ("alice", alice) if i % 2 == 0 else ("bob", bob)
            r, d, dt = await ask(c, tok, q, f"pub-{i}")
            srcs.append(d.get("source"))
            answers.append(d.get("answer"))
            if i < 4:
                print(f"  {who}: {r.status_code} source={d.get('source'):<5} scope={d.get('cache_scope'):<7} tokens={d.get('tokens'):<4} {dt:.1f}ms")
        st = await stats(c)
        hit_rate = st["cache_hits"] / (st["cache_hits"] + st["cache_misses"])
        print(f"  共 10 次：source=model {srcs.count('model')} 次、source=cache {srcs.count('cache')} 次 → "
              f"llm_calls={st['llm_calls']}，命中率 {st['cache_hits']}/{st['cache_hits'] + st['cache_misses']} = {hit_rate:.0%}，10 个答案完全一致={len(set(answers)) == 1}")
        tr = (await c.get("/v1/cache/ttl", params={"question": q}, headers=auth(alice))).json()
        print(f"  缓存键 {tr['key']}（作用域 {tr['scope']}）TTL={tr['ttl']}s（默认 300s）")

        print("个人题：alice / bob 问同一句「我的账号为什么被锁了？」")
        qp = "我的账号为什么被锁了？"
        ra, da, _ = await ask(c, alice, qp, "per-a1")
        rb, db, _ = await ask(c, bob, qp, "per-b1")
        print(f"  alice: source={da.get('source')} scope={da.get('cache_scope')} answer[:28]={da['answer'][:28]}")
        print(f"  bob  : source={db.get('source')} scope={db.get('cache_scope')} answer[:28]={db['answer'][:28]}")
        print(f"  串数据检查：bob 的答案含 alice={'alice' in db['answer']}、含 bob={'bob' in db['answer']}；"
              f"两次都是 source=model（说明个人题不复用别人的缓存）")
        ra2, da2, _ = await ask(c, alice, qp, "per-a2")
        st2 = await stats(c)
        print(f"  alice 再问一次 → source={da2.get('source')} scope={da2.get('cache_scope')}（自己的缓存可命中）")
        print(f"  总账：llm_calls={st2['llm_calls']}（公共 1 + alice 个人 1 + bob 个人 1），cache_hits={st2['cache_hits']}，cache_misses={st2['cache_misses']}")
        SUMMARY["sec3"] = {"public_hit_rate": round(hit_rate, 3), "public_hits": st["cache_hits"], "public_misses": st["cache_misses"],
                           "total_llm_calls": st2["llm_calls"], "ttl": tr["ttl"]}


# ------------------------------------------------------------------ 段 4
async def sec4_rate_limit() -> None:
    print("\n" + "=" * 78)
    print("【4】限流：按用户固定窗口（演示 5 次 / 60 秒），超限 429 + Retry-After")
    print("=" * 78)
    async with Server("rate", rate_limit=5, rate_window=60.0) as s:
        c = s.client
        alice = await token_of(c, "alice")
        bob = await token_of(c, "bob")
        codes = []
        for i in range(8):
            r, d, _ = await ask(c, alice, f"CVE-2024-1001{i % 4} 的危害等级是什么？", f"rl-{i}")
            codes.append(r.status_code)
            extra = ""
            if r.status_code == 429:
                extra = f" Retry-After={r.headers.get('Retry-After')} detail={d.get('detail')}"
            print(f"  alice 第{i + 1}次: {r.status_code} remaining={r.headers.get('X-RateLimit-Remaining')}{extra}")
        r, d, _ = await ask(c, bob, "CVE-2024-10012 的危害等级是什么？", "rl-bob-1")
        print(f"  同一刻 bob 第 1 次: {r.status_code} remaining={r.headers.get('X-RateLimit-Remaining')}（限流按用户隔离）")
        st = await stats(c)
        print(f"  统计：alice 8 次 → 200×{codes.count(200)} / 429×{codes.count(429)}；rate_limited={st['rate_limited']}")
        SUMMARY["sec4"] = {"codes": codes, "rate_limited": st["rate_limited"]}


# ------------------------------------------------------------------ 段 5
async def sec5_queue() -> None:
    print("\n" + "=" * 78)
    print("【5】长任务队列：asyncio.Queue + worker 池（提交即返回，后台多步执行）")
    print("=" * 78)
    qs = [f"CVE-2024-1001{i % 5} 的危害等级是什么？" for i in range(12)]

    async def run_batch(workers: int, n: int = 12):
        async with Server(f"q{workers}", workers=workers, sim_latency=0.2, sim_task_step=0.2, rate_limit=1000) as s:
            c = s.client
            tok = await token_of(c, "alice")
            t_start = time.perf_counter()
            subs = []
            submit_ms = []
            for i in range(n):
                t0 = time.perf_counter()
                r = await c.post("/v1/tasks", json={"question": qs[i], "request_id": f"task-{workers}-{i}"}, headers=auth(tok))
                submit_ms.append((time.perf_counter() - t0) * 1000)
                subs.append((r.status_code, r.json()))
            # 轮询到全部结束
            done_at = {}
            while len(done_at) < n:
                for i, (code, body) in enumerate(subs):
                    if i in done_at:
                        continue
                    tid = body["task_id"]
                    rr = await c.get(f"/v1/tasks/{tid}", headers=auth(tok))
                    if rr.status_code == 200 and rr.json().get("status") in ("done", "failed"):
                        done_at[i] = time.perf_counter() - t_start
                await asyncio.sleep(0.02)
            wall = time.perf_counter() - t_start
            st = await stats(c)
            lat = [round(v, 3) for v in done_at.values()]
            return {"workers": workers, "submit_avg_ms": round(sum(submit_ms) / n, 1), "wall_s": round(wall, 3),
                    "task_lat_avg_s": round(sum(done_at.values()) / n, 3), "task_lat_max_s": round(max(done_at.values()), 3),
                    "llm_calls": st["llm_calls"], "peak": st["model_concurrency_peak"], "sample": subs[0][1], "lat": lat}

    r3 = await run_batch(3)
    print(f"workers=3，提交 {len(qs)} 个任务：POST /v1/tasks 平均 {r3['submit_avg_ms']} ms 就返回 202（不等执行）")
    print(f"  首个响应：{json.dumps(r3['sample'], ensure_ascii=False)}")
    print(f"  全部完成总耗时 {r3['wall_s']} s（单任务 0.6s = 模型 0.2 + 工具 0.2 + 模型 0.2；12 个任务 ÷ 3 workers = 4 批 ≈ 2.4s）")
    print(f"  单任务从提交到 done：平均 {r3['task_lat_avg_s']} s，最慢 {r3['task_lat_max_s']} s；llm_calls={r3['llm_calls']}（12 任务 × 2 次模型），模型并发峰值={r3['peak']}")
    r12 = await run_batch(12)
    print(f"workers=12（同一批 12 个任务）：总耗时 {r12['wall_s']} s，单任务平均 {r12['task_lat_avg_s']} s，"
          f"模型并发峰值={r12['peak']}（排队长短是给下游减压的旋钮）")

    # 队列满
    async with Server("qfull", workers=1, queue_max=2, sim_latency=0.5, sim_task_step=0.5, rate_limit=1000) as s:
        c = s.client
        tok = await token_of(c, "alice")
        codes = []
        for i in range(6):
            r = await c.post("/v1/tasks", json={"question": qs[i], "request_id": f"full-{i}"}, headers=auth(tok))
            codes.append(r.status_code)
        st = await stats(c)
        print(f"队列满测试（workers=1, queue_max=2, 连提 6 个）：状态码 {codes} → 接收 {codes.count(202)}、拒收 503×{codes.count(503)}，"
              f"task_rejected_queue_full={st['task_rejected_queue_full']}")
    # 幂等提交 + 越权查看（单独起一个干净服务）
    async with Server("qdup", workers=1, sim_latency=0.2, sim_task_step=0.2, rate_limit=1000) as s:
        c = s.client
        tok = await token_of(c, "alice")
        tok_b = await token_of(c, "bob")
        r1 = await c.post("/v1/tasks", json={"question": qs[0], "request_id": "dup-x"}, headers=auth(tok))
        r2 = await c.post("/v1/tasks", json={"question": qs[0], "request_id": "dup-x"}, headers=auth(tok))
        print(f"同 request_id 提交两次：第 1 次 {r1.status_code} {r1.json().get('task_id')}；第 2 次 {r2.status_code} {r2.json().get('task_id')} replayed={r2.json().get('replayed')}（同一 task_id，不重复建）")
        tid = r1.json().get("task_id")
        rb = await c.get(f"/v1/tasks/{tid}", headers=auth(tok_b))
        print(f"bob 查 alice 的 task_id → {rb.status_code} detail={rb.json().get('detail')}（按用户隔离）")
    SUMMARY["sec5"] = {"workers_3": {k: r3[k] for k in ("submit_avg_ms", "wall_s", "task_lat_avg_s", "task_lat_max_s", "llm_calls", "peak")},
                       "workers_12": {k: r12[k] for k in ("wall_s", "task_lat_avg_s", "peak")}, "full_codes": codes}


# ------------------------------------------------------------------ 段 6
async def _load(client: httpx.AsyncClient, tok: str, questions: list[str], concurrency: int, prefix: str):
    n = len(questions)
    idx = 0
    lock = asyncio.Lock()
    out: list[tuple[int, float, str]] = []

    async def worker():
        nonlocal idx
        while True:
            async with lock:
                if idx >= n:
                    return
                i = idx
                idx += 1
            q = questions[i]
            t0 = time.perf_counter()
            try:
                r = await client.post("/v1/ask", json={"question": q, "request_id": f"{prefix}-{i}"}, headers=auth(tok))
                dt = (time.perf_counter() - t0) * 1000
                src = r.json().get("source", "-") if r.status_code == 200 else "-"
                out.append((r.status_code, dt, src))
            except Exception as e:  # 网络层异常也算错误
                out.append((0, (time.perf_counter() - t0) * 1000, f"exc:{type(e).__name__}"))

    await asyncio.gather(*[asyncio.create_task(worker()) for _ in range(concurrency)])
    return out


def _report(label: str, res, st: dict, elapsed: float) -> dict:
    lats = [r[1] for r in res]
    codes = [r[0] for r in res]
    errs = sum(1 for c in codes if c != 200)
    hits = sum(1 for r in res if r[2] == "cache")
    total = st["cache_hits"] + st["cache_misses"]
    rps = len(res) / elapsed if elapsed else 0
    print(f"  {label}")
    print(f"    请求数={len(res)} 并发={CONC} 总耗时={elapsed:.2f}s 吞吐≈{rps:.0f} req/s")
    print(f"    P50={pct(lats, 50):.1f}ms P95={pct(lats, 95):.1f}ms P99={pct(lats, 99):.1f}ms 平均={sum(lats) / len(lats):.1f}ms")
    print(f"    状态码：200×{codes.count(200)} / 429×{codes.count(429)} / 其他×{len(codes) - codes.count(200) - codes.count(429)} → "
          f"错误率 {errs / len(res):.1%}；source=cache {hits} 次；命中率(统计) {st['cache_hits']}/{total}"
          f"={st['cache_hits'] / total if total else 0:.0%}；模型调用 {st['llm_calls']} 次，模型并发峰值 {st['model_concurrency_peak']}")
    return {"p50": round(pct(lats, 50), 1), "p95": round(pct(lats, 95), 1), "p99": round(pct(lats, 99), 1),
            "avg": round(sum(lats) / len(lats), 1), "errors": errs, "hit_rate": round(hits / len(res), 3),
            "llm_calls": st["llm_calls"], "peak": st["model_concurrency_peak"], "elapsed_s": round(elapsed, 2),
            "rps": round(rps, 1)}


CONC = 100


async def sec6_load() -> None:
    print("\n" + "=" * 78)
    print(f"【6】压测：{CONC} 并发 · 200 请求（模拟模型固定延迟 200 ms；非流式 → 延迟是整答延迟）")
    print("=" * 78)
    out: dict = {}

    # A. 热缓存：同一题先预热，再 200 次
    async with Server("loadA", model_concurrency=10, sim_latency=0.2, rate_limit=10_000, cache_ttl=300) as s:
        c = s.client
        tok = await token_of(c, "alice")
        await ask(c, tok, "CVE-2024-10012 的危害等级是什么？", "warm-0")
        st0 = await stats(c)
        t0 = time.perf_counter()
        res = await _load(c, tok, ["CVE-2024-10012 的危害等级是什么？"] * 200, CONC, "loadA")
        el = time.perf_counter() - t0
        st = await stats(c)
        out["A_hot_cache"] = _report("A 热缓存（同一题 200 次，预热 1 次不计入）", res, st, el)
        out["A_hot_cache"]["before"] = {"llm": st0["llm_calls"], "hits": st0["cache_hits"], "misses": st0["cache_misses"]}

    # B. 冷缓存：200 个不同问题，全部打模型；模型并发上限 10
    async with Server("loadB", model_concurrency=10, sim_latency=0.2, rate_limit=10_000) as s:
        c = s.client
        tok = await token_of(c, "alice")
        qs = [f"CVE-2024-{10000 + i} 的危害等级是什么？" for i in range(200)]
        t0 = time.perf_counter()
        res = await _load(c, tok, qs, CONC, "loadB")
        el = time.perf_counter() - t0
        st = await stats(c)
        out["B_cold_sem10"] = _report("B 冷缓存（200 个不同问题，模型并发上限 10）", res, st, el)

    # C. 冷缓存、不限并发
    async with Server("loadC", model_concurrency=0, sim_latency=0.2, rate_limit=10_000) as s:
        c = s.client
        tok = await token_of(c, "alice")
        qs = [f"CVE-2025-{20000 + i} 的危害等级是什么？" for i in range(200)]
        t0 = time.perf_counter()
        res = await _load(c, tok, qs, CONC, "loadC")
        el = time.perf_counter() - t0
        st = await stats(c)
        out["C_cold_unbounded"] = _report("C 冷缓存（同 B，但关掉模型并发上限：延迟降、下游瞬时压力升）", res, st, el)

    SUMMARY["sec6"] = out


# ------------------------------------------------------------------ 段 7
async def sec7_real() -> None:
    print("\n" + "=" * 78)
    print(f"【7】真实 {MODEL} 端到端（sim 段压测用模拟模型；这 5 次真实调用验证代码路径）")
    print("=" * 78)
    if not os.getenv("LLM_API_KEY"):
        print("  跳过：LLM_API_KEY 未配置")
        return
    async with Server("real", llm_mode="real", model_concurrency=5, rate_limit=1000, workers=1, cache_ttl=120, sim_task_step=0.05) as s:
        c = s.client
        tok = await token_of(c, "alice")
        tok_b = await token_of(c, "bob")
        q = "用一句话说明 CVSS 评分里「高危」通常对应哪个分数区间？"
        try:
            r, d, dt = await ask(c, tok, q, "real-1")
            print(f"  问（冷）: {r.status_code} source={d.get('source')} model={d.get('model')} tokens={d.get('tokens')} {dt:.0f}ms")
            print(f"    answer[:90]={d.get('answer', '')[:90]}")
            r2, d2, dt2 = await ask(c, tok, q, "real-2")
            print(f"  问（热）: {r2.status_code} source={d2.get('source')} cache_hit={d2.get('cache_hit')} tokens={d2.get('tokens')} {dt2:.0f}ms 答案一致={d2.get('answer') == d.get('answer')}")
            qp = "我的账号被锁了，按处置流程我第一步该做什么？请一句话回答。"
            ra, da, dta = await ask(c, tok, qp, "real-a")
            rb, db, dtb = await ask(c, tok_b, qp, "real-b")
            pa = await ask(c, tok, qp, "real-a2")
            print(f"  个人题 alice: source={da.get('source')} scope={da.get('cache_scope')} tokens={da.get('tokens')} {dta:.0f}ms answer[:60]={da.get('answer', '')[:60]}")
            print(f"  个人题 bob  : source={db.get('source')} scope={db.get('cache_scope')} tokens={db.get('tokens')} {dtb:.0f}ms")
            print(f"  alice 再问: source={pa[1].get('source')} scope={pa[1].get('cache_scope')}（个人题自己的缓存命中）")
            # 长任务（真实模型 2 次调用）
            t0 = time.perf_counter()
            rt = await c.post("/v1/tasks", json={"question": "要统计高危漏洞数量并算出平均 CVSS 评分，需要哪几步？", "request_id": "real-task-1"}, headers=auth(tok))
            tid = rt.json()["task_id"]
            rec = None
            while time.perf_counter() - t0 < 90:
                rr = await c.get(f"/v1/tasks/{tid}", headers=auth(tok))
                rec = rr.json()
                if rec.get("status") in ("done", "failed"):
                    break
                await asyncio.sleep(0.2)
            dur = time.perf_counter() - t0
            ans = str(rec.get("answer", ""))
            print(f"  长任务: {rt.status_code} task_id={tid} status={rec.get('status')} 耗时 {dur:.1f}s tokens={rec.get('tokens')} steps={rec.get('steps') and len(rec.get('steps'))}")
            print(f"    answer[:90]={ans[:90]}")
            st = await stats(c)
            print(f"  本段统计：llm_calls={st['llm_calls']} cache_hits={st['cache_hits']} cache_misses={st['cache_misses']} task_done={st['task_done']}")
            SUMMARY["sec7"] = {"ask_source": d.get("source"), "ask_tokens": d.get("tokens"), "model": d.get("model"),
                              "answer": d.get("answer", "")[:120], "cache_replay_source": d2.get("source"),
                              "personal_scopes": [da.get("cache_scope"), db.get("cache_scope")],
                              "task": {"status": rec.get("status"), "tokens": rec.get("tokens"), "dur_s": round(dur, 1),
                                       "answer": ans[:120]},
                              "stats": {"llm_calls": st["llm_calls"], "cache_hits": st["cache_hits"], "cache_misses": st["cache_misses"]}}
        except Exception as e:
            print(f"  真实调用失败（如实记录，不伪造）：{type(e).__name__}: {str(e)[:200]}")
            SUMMARY["sec7"] = {"error": f"{type(e).__name__}: {str(e)[:200]}"}


# ------------------------------------------------------------------ main
async def main() -> None:
    print("=" * 78)
    print("Agent API 实测（FastAPI + redis.asyncio/fakeredis + asyncio.Queue + JWT）")
    print(f"环境：Python {platform.python_version()} / fastapi {fastapi.__version__} / uvicorn {uvicorn.__version__} / "
          f"httpx {httpx.__version__} / redis-py {redis.__version__} / fakeredis {fakeredis.__version__}")
    print("Redis：services/api/mini_redis.py（自写的最小 RESP 服务端，真 TCP + 真 redis-py；本机无 Docker/WSL 起不了真 Redis）；"
          "fakeredis 作为无服务端时的备用实现")
    print(f"模型：压测段用 sim（固定 200 ms，可复现）；第 7 段走真实 {MODEL}")
    print("=" * 78)
    t0 = time.perf_counter()
    await sec1_jwt()
    await sec2_idem()
    await sec3_cache()
    await sec4_rate_limit()
    await sec5_queue()
    await sec6_load()
    await sec7_real()
    print(f"\n完成：总耗时 {time.perf_counter() - t0:.1f}s")
    (HERE / "summary_api.json").write_text(json.dumps(SUMMARY, ensure_ascii=False, indent=2), encoding="utf-8")


if __name__ == "__main__":
    asyncio.run(main())
