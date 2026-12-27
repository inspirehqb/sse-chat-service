#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""评测门禁（Eval-Loop 的「判定 + 门禁动作」）：读基线 → 跑固定评测集 → 判阈值 → 退出码就是门禁。

只用标准库（urllib / json / csv / statistics），任何 Python 3 环境都能直接跑，不需要装依赖。
三层分工：
  第 1 层 pytest 单测（零 token，秒级）       → eval/tests/，由 ci/run_ci.sh 先跑
  第 2 层 规则型评测（本脚本 --real）         → FAQ 短路 / 缓存回放 / 个人数据隔离 / 关键词命中 / 链路完整性 / 成本 / 延迟
  第 3 层 大模型评审（如忠实度、相关性打分）   → 不在本脚本里

用法：
  python eval_gate.py --set minimal --dry-run                         # 只校验基线 + 评测集格式（不联网、不花钱）
  python eval_gate.py --set full --dry-run
  python eval_gate.py --set minimal --real --base http://127.0.0.1:8123
  python eval_gate.py --set minimal --real --override avg_micro_per_request.max=1   # 故意把阈值改严 → 退出码 1
  python eval_gate.py --metrics-json fake_metrics.json                # 用已采集的指标离线判门禁
退出码：0 通过 / 1 门禁拦住（不通过）/ 2 脚本或环境异常（评测集坏了、服务连不上）
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
SET_PATHS = {
    "minimal": HERE / "eval_sets" / "minimal_20.jsonl",
    "full": HERE / "eval_sets" / "full_50.jsonl",
}
SET_EXPECTED_COUNT = {"minimal": 20, "full": 50}
BASELINE_PATH = HERE / "baseline.json"
HISTORY_PATH = HERE / "eval_history.csv"
REPORT_PATH = HERE / "eval_report.txt"

EXIT_PASS, EXIT_BLOCK, EXIT_ERROR = 0, 1, 2

HISTORY_FIELDS = [
    "timestamp", "run_tag", "set", "mode", "baseline_version", "passed", "pass_rate",
    "faq_zero_token", "hot_cache_p95_ms", "overall_p95_ms", "cache_hit_rate",
    "trace_completeness", "avg_micro_per_request", "avg_micro_per_llm_call",
    "llm_error_rate", "total_tokens", "cost_yuan", "duration_s", "failures",
]

ALLOWED_CATEGORIES = {
    "faq_shortcircuit", "cache_replay", "personal_scope", "keyword_qa", "concise", "no_cache",
}
ALLOWED_REQUEST_FIELDS = {"no_cache", "concise", "trim", "history"}


class GateScriptError(RuntimeError):
    """脚本 / 环境层面的错误（退出码 2），与「门禁拦住」（退出码 1）区分开。"""


# ------------------------------------------------------------------ 评测集 / 基线校验
def validate_case(case: object, idx: int) -> list[str]:
    errs: list[str] = []
    where = f"第 {idx + 1} 行"
    if not isinstance(case, dict):
        return [f"{where}：不是 JSON 对象"]
    cid = case.get("id")
    if not isinstance(cid, str) or not cid.strip():
        errs.append(f"{where}：缺少字符串 id")
    cat = case.get("category")
    if cat not in ALLOWED_CATEGORIES:
        errs.append(f"{where}：category={cat!r} 不在允许集合 {sorted(ALLOWED_CATEGORIES)}")
    if not isinstance(case.get("question"), str) or not case["question"].strip():
        errs.append(f"{where}：question 为空")
    req = case.get("request", {})
    if not isinstance(req, dict):
        errs.append(f"{where}：request 必须是对象")
    else:
        bad = set(req) - ALLOWED_REQUEST_FIELDS
        if bad:
            errs.append(f"{where}：request 含未知字段 {sorted(bad)}")
    exp = case.get("expect")
    if not isinstance(exp, dict):
        errs.append(f"{where}：缺少 expect 对象")
        return errs
    src = exp.get("source_any")
    if not isinstance(src, list) or not src or not all(isinstance(s, str) for s in src):
        errs.append(f"{where}：expect.source_any 必须是非空字符串数组")
    for key in ("must_contain_any", "must_not_contain"):
        v = exp.get(key)
        if v is not None and (not isinstance(v, list) or not all(isinstance(x, str) and x for x in v)):
            errs.append(f"{where}：expect.{key} 必须是非空字符串数组")
    if exp.get("replay") and cat != "cache_replay":
        errs.append(f"{where}：replay=true 只允许用在 cache_replay 类")
    if exp.get("personal_scope") and cat != "personal_scope":
        errs.append(f"{where}：personal_scope=true 只允许用在 personal_scope 类")
    if cat == "faq_shortcircuit" and not exp.get("tokens_zero"):
        errs.append(f"{where}：FAQ（Frequently Asked Questions，常见问题）短路用例必须声明 tokens_zero=true")
    return errs


def load_eval_set(path: Path, expected_count: int | None = None) -> tuple[list[dict], list[str]]:
    if not path.exists():
        return [], [f"评测集不存在：{path}"]
    cases: list[dict] = []
    errs: list[str] = []
    seen: set[str] = set()
    with path.open("r", encoding="utf-8") as fh:
        for i, line in enumerate(fh):
            line = line.strip()
            if not line:
                continue
            try:
                case = json.loads(line)
            except Exception as e:
                errs.append(f"第 {i + 1} 行：JSON 解析失败 {e}")
                continue
            errs += validate_case(case, i)
            if isinstance(case, dict) and isinstance(case.get("id"), str):
                if case["id"] in seen:
                    errs.append(f"第 {i + 1} 行：id 重复 {case['id']}")
                seen.add(case["id"])
                cases.append(case)
    if expected_count is not None and len(cases) != expected_count:
        errs.append(f"评测集条数 {len(cases)} ≠ 期望 {expected_count}（{path.name}）")
    return cases, errs


def load_baseline(path: Path = BASELINE_PATH) -> dict:
    if not path.exists():
        raise GateScriptError(f"基线文件不存在：{path}")
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception as e:
        raise GateScriptError(f"基线文件不是合法 JSON：{e}")
    if not isinstance(data, dict):
        raise GateScriptError("基线文件顶层必须是对象")
    th = data.get("thresholds")
    if not isinstance(th, dict) or not th:
        raise GateScriptError("基线缺少 thresholds 对象")
    for k, rule in th.items():
        if not isinstance(rule, dict) or not ({"min", "max"} & set(rule)):
            raise GateScriptError(f"阈值 {k} 必须包含 min 或 max 数值")
        for b in ("min", "max"):
            if b in rule and not isinstance(rule[b], (int, float)):
                raise GateScriptError(f"阈值 {k}.{b} 必须是数字")
    return data


def apply_overrides(thresholds: dict, overrides: list[str]) -> list[str]:
    """--override metric.bound=value，例如 avg_micro_per_request.max=1、faithfulness.min=0.85。"""
    out: list[str] = []
    for item in overrides or []:
        if "=" not in item or "." not in item.split("=", 1)[0]:
            raise GateScriptError(f"--override 格式应为 metric.min|max=value，收到 {item!r}")
        lhs, rhs = item.split("=", 1)
        metric, bound = lhs.rsplit(".", 1)
        if bound not in ("min", "max"):
            raise GateScriptError(f"--override 的边界只能是 min/max，收到 {bound!r}")
        try:
            val = float(rhs)
        except ValueError:
            raise GateScriptError(f"--override 的值必须是数字，收到 {rhs!r}")
        thresholds.setdefault(metric, {})[bound] = val
        out.append(f"{metric}.{bound}={val}")
    return out


# ------------------------------------------------------------------ 纯函数：单条判定 / 阈值判定
def judge_case(case: dict, resp: dict, *, user: str | None = None,
               replay_resp: dict | None = None, probe_resp: dict | None = None,
               probe_user: str | None = None) -> list[str]:
    """对一条用例的响应做规则判定，返回失败原因列表（空列表 = 通过）。

    resp / replay_resp / probe_resp 就是 /v1/ask 的 JSON 响应体。
    """
    fails: list[str] = []
    exp = case.get("expect", {})
    ans = str(resp.get("answer") or "")
    src = resp.get("source")

    src_any = exp.get("source_any") or []
    if src_any and src not in src_any:
        fails.append(f"source={src!r} 不在期望 {src_any}")
    if exp.get("tokens_zero"):
        if resp.get("tokens") != 0 or resp.get("in_tokens") != 0 or resp.get("out_tokens") != 0:
            fails.append(f"期望 tokens=0（规则短路），实际 tokens={resp.get('tokens')} "
                         f"in={resp.get('in_tokens')} out={resp.get('out_tokens')}")
    any_kw = exp.get("must_contain_any")
    if any_kw:
        low = ans.lower()
        if not any(k.lower() in low for k in any_kw):
            fails.append(f"答案未命中任一关键词 {any_kw}；答案前 60 字={ans[:60]!r}")
    none_kw = exp.get("must_not_contain")
    if none_kw:
        low = ans.lower()
        for k in none_kw:
            if k.lower() in low:
                fails.append(f"答案出现禁止词 {k!r}")
    min_chars = exp.get("min_answer_chars")
    if min_chars is not None and len(ans.strip()) < min_chars:
        fails.append(f"答案过短：{len(ans.strip())} < {min_chars} 字")
    max_out = exp.get("max_out_tokens")
    if max_out is not None:
        if src != "model":
            fails.append(f"max_out_tokens 只能在真走模型时校验，实际 source={src!r}")
        elif int(resp.get("out_tokens") or 0) > max_out:
            fails.append(f"输出 token {resp.get('out_tokens')} 超过上限 {max_out}（concise 约束没生效？）")
    if exp.get("cache_scope") is not None and resp.get("cache_scope") != exp["cache_scope"]:
        fails.append(f"cache_scope={resp.get('cache_scope')!r} 期望 {exp['cache_scope']!r}")
    if exp.get("replay"):
        if replay_resp is None:
            fails.append("缺少第二次回放响应")
        else:
            if replay_resp.get("source") != "cache":
                fails.append(f"第二次回放应命中缓存 source=cache，实际 {replay_resp.get('source')!r}")
            if replay_resp.get("cache_hit") is not True:
                fails.append("第二次回放 cache_hit 不是 true")
            if replay_resp.get("tokens") != 0:
                fails.append(f"第二次回放 tokens 应为 0，实际 {replay_resp.get('tokens')}")
            if str(replay_resp.get("answer") or "") != ans:
                fails.append("第二次回放答案与第一次不一致")
    if exp.get("personal_scope"):
        if user is not None:
            want = f"user:{user}"
            if resp.get("cache_scope") != want:
                fails.append(f"个人题 cache_scope={resp.get('cache_scope')!r} 期望 {want!r}（个人数据不能跨用户共享缓存）")
        if probe_resp is None:
            fails.append("缺少跨用户探针响应")
        elif probe_user is not None:
            want_probe = f"user:{probe_user}"
            if probe_resp.get("cache_scope") != want_probe:
                fails.append(f"探针用户 {probe_user} 的 cache_scope={probe_resp.get('cache_scope')!r} "
                             f"期望 {want_probe!r}（串到别人缓存了）")
            if probe_user != user and resp.get("cache_scope") == probe_resp.get("cache_scope"):
                fails.append("两个不同用户拿到了同一个 cache_scope")
    return fails


def evaluate_gate(metrics: dict, thresholds: dict) -> tuple[bool, list[dict]]:
    """把实测指标与阈值逐条比对，返回 (是否全通过, 明细行)。纯函数，单测直接调用。"""
    rows: list[dict] = []
    all_ok = True
    for metric, rule in thresholds.items():
        val = metrics.get(metric)
        ok = True
        why = ""
        if val is None:
            ok = False
            why = "指标缺失"
        else:
            try:
                v = float(val)
            except (TypeError, ValueError):
                ok = False
                why = f"指标不是数字：{val!r}"
            else:
                if "min" in rule and v < float(rule["min"]) - 1e-9:
                    ok = False
                    why = f"低于下限 {rule['min']}（实测 {v}）"
                if "max" in rule and v > float(rule["max"]) + 1e-9:
                    ok = False
                    why = f"超过上限 {rule['max']}（实测 {v}）"
        all_ok = all_ok and ok
        rule_txt = " 且 ".join(
            ([f">={rule['min']}"] if "min" in rule else []) + ([f"<={rule['max']}"] if "max" in rule else []))
        rows.append({"metric": metric, "value": val, "rule": rule_txt,
                     "ok": ok, "why": why, "desc": rule.get("desc", "")})
    return all_ok, rows


# ------------------------------------------------------------------ HTTP（标准库，带 429 重试）
def _http(method: str, url: str, payload: dict | None = None, headers: dict | None = None,
          timeout: float = 60.0, retries: int = 2) -> tuple[int, dict | str, dict]:
    """返回 (status, body, headers)。连接失败 / 超时抛 GateScriptError；HTTP 4xx/5xx 不抛，交给调用方判。"""
    data = None
    hdrs = {"Accept": "application/json"}
    if headers:
        hdrs.update(headers)
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        hdrs["Content-Type"] = "application/json; charset=utf-8"
    for attempt in range(retries + 1):
        req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read().decode("utf-8", errors="replace")
                try:
                    body: dict | str = json.loads(raw)
                except Exception:
                    body = raw
                return r.status, body, dict(r.headers)
        except urllib.error.HTTPError as e:
            raw = e.read().decode("utf-8", errors="replace") if hasattr(e, "read") else ""
            try:
                body = json.loads(raw)
            except Exception:
                body = raw
            if e.code in (429, 503) and attempt < retries:
                time.sleep(min(5.0, float(e.headers.get("Retry-After", "1") or 1)))
                continue
            return e.code, body, dict(e.headers or {})
        except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as e:
            raise GateScriptError(f"请求失败 {method} {url}：{e}")
    raise GateScriptError(f"请求重试仍失败 {method} {url}")


class ApiClient:
    def __init__(self, base: str, timeout: float = 60.0):
        self.base = base.rstrip("/")
        self.timeout = timeout
        self.tokens: dict[str, str] = {}

    def health(self) -> dict:
        st, body, _ = _http("GET", f"{self.base}/health", timeout=self.timeout)
        if st != 200 or not isinstance(body, dict):
            raise GateScriptError(f"/health 返回 {st}：{body}")
        return body

    def token(self, user: str) -> str:
        if user not in self.tokens:
            st, body, _ = _http("POST", f"{self.base}/v1/auth/token", {"user": user}, timeout=self.timeout)
            if st != 200 or not isinstance(body, dict) or not body.get("token"):
                raise GateScriptError(f"取 token 失败 user={user}：{st} {body}")
            self.tokens[user] = body["token"]
        return self.tokens[user]

    def ask(self, user: str, question: str, request: dict | None = None) -> tuple[int, dict, float]:
        payload = {"question": question}
        for k, v in (request or {}).items():
            payload[k] = v
        t0 = time.perf_counter()
        st, body, _ = _http("POST", f"{self.base}/v1/ask", payload,
                            headers={"Authorization": f"Bearer {self.token(user)}"}, timeout=self.timeout)
        elapsed_ms = round((time.perf_counter() - t0) * 1000, 1)
        if not isinstance(body, dict):
            body = {"_raw": body}
        return st, body, elapsed_ms

    def cost(self) -> dict:
        st, body, _ = _http("GET", f"{self.base}/v1/cost", timeout=self.timeout)
        if st != 200 or not isinstance(body, dict):
            raise GateScriptError(f"/v1/cost 返回 {st}：{body}")
        return body

    def trace(self, trace_id: str) -> dict:
        st, body, _ = _http("GET", f"{self.base}/v1/traces/{trace_id}", timeout=self.timeout)
        if st != 200 or not isinstance(body, dict):
            return {}
        return body

    def metrics_text(self) -> str:
        st, body, _ = _http("GET", f"{self.base}/v1/metrics", timeout=self.timeout)
        return body if isinstance(body, str) else ""


# ------------------------------------------------------------------ 小工具
def p95(values: list[float]) -> float | None:
    if not values:
        return None
    s = sorted(values)
    idx = max(0, math.ceil(0.95 * len(s)) - 1)
    return round(s[idx], 1)


def _delta(after: dict, before: dict, key: str) -> float:
    return float(after.get(key) or 0) - float(before.get(key) or 0)


def _trace_names_and_check(trace: dict, need_llm: bool) -> tuple[bool, str]:
    spans = trace.get("spans") or []
    names = [s.get("name") for s in spans]
    if "http.request" not in names:
        return False, f"链路缺 http.request Span（实际 {names}）"
    if need_llm and "gen_ai.chat" not in names:
        return False, f"模型回答的链路缺 gen_ai.chat Span（实际 {names}）"
    return True, ""


# ------------------------------------------------------------------ 真跑评测集
def run_suite(client: ApiClient, cases: list[dict], run_tag: str) -> tuple[dict, list[dict], dict]:
    """逐条打 /v1/ask 并判定，返回 (metrics, case_results, extra)。"""
    health = client.health()
    users = [f"eval-{run_tag}-{c}" for c in "abcd"]
    for u in users:                       # 先取 token，避免把 /v1/auth/token 的请求算进成本增量
        client.token(u)

    cost_before = client.cost()
    trace_expected = trace_ok = 0
    t_start = time.perf_counter()

    results: list[dict] = []
    all_ms: list[float] = []
    replay_ms: list[float] = []
    replay_total = replay_hits = 0
    faq_max_tokens = 0
    total_tokens = 0
    failures_summary: list[str] = []

    for i, case in enumerate(cases):
        exp = case.get("expect", {})
        req = case.get("request", {}) or {}
        user = users[i % len(users)]
        st, resp, elapsed = client.ask(user, case["question"], req)
        fails: list[str] = []
        if st != 200:
            fails.append(f"HTTP {st}：{str(resp.get('detail') or resp)[:160]}")
        else:
            total_tokens += int(resp.get("tokens") or 0)
            all_ms.append(float(resp.get("ms") if resp.get("ms") is not None else elapsed))

        replay_resp = probe_resp = None
        probe_user = None

        if st == 200 and exp.get("replay"):
            replay_total += 1
            st2, replay_resp, elapsed2 = client.ask(user, case["question"], req)
            if st2 != 200:
                fails.append(f"回放 HTTP {st2}：{str(replay_resp.get('detail') or replay_resp)[:120]}")
            else:
                replay_ms.append(float(replay_resp.get("ms") if replay_resp.get("ms") is not None else elapsed2))
                if replay_resp.get("source") == "cache":
                    replay_hits += 1
        if st == 200 and exp.get("personal_scope"):
            probe_user = users[(i + 1) % len(users)]
            st3, probe_resp, _ = client.ask(probe_user, case["question"], req)
            if st3 != 200:
                fails.append(f"跨用户探针 HTTP {st3}：{str(probe_resp.get('detail') or probe_resp)[:120]}")

        if st == 200:
            fails += judge_case(case, resp, user=user, replay_resp=replay_resp,
                                probe_resp=probe_resp if exp.get("personal_scope") else None,
                                probe_user=probe_user)

        # 链路完整性：主请求的 trace 必须能取到 Span
        if st == 200:
            trace_expected += 1
            tid = resp.get("trace_id")
            need_llm = resp.get("source") == "model"
            if not tid:
                fails.append("响应没有 trace_id（埋点丢了？）")
            else:
                tr = client.trace(tid)
                ok, why = _trace_names_and_check(tr, need_llm=need_llm)
                if ok:
                    trace_ok += 1
                else:
                    fails.append(why)

        if case.get("category") == "faq_shortcircuit":
            faq_max_tokens = max(faq_max_tokens, int(resp.get("tokens") or 0))

        ok_case = not fails
        results.append({
            "id": case.get("id"), "category": case.get("category"), "question": case["question"],
            "status": st, "source": resp.get("source"), "cache_scope": resp.get("cache_scope"),
            "tokens": resp.get("tokens"), "in_tokens": resp.get("in_tokens"),
            "out_tokens": resp.get("out_tokens"), "ms": resp.get("ms"),
            "trace_id": resp.get("trace_id"), "passed": ok_case, "failures": fails,
        })
        if not ok_case:
            failures_summary.append(f"{case.get('id')}: " + "；".join(fails))

    duration_s = round(time.perf_counter() - t_start, 1)
    cost_after = client.cost()

    t_before = cost_before.get("totals", {}) or {}
    t_after = cost_after.get("totals", {}) or {}
    d_req = _delta(t_after, t_before, "requests")
    d_llm = _delta(t_after, t_before, "llm_calls")
    d_err = _delta(t_after, t_before, "llm_errors")
    d_micro = _delta(t_after, t_before, "micro")
    d_tok_in = _delta(t_after, t_before, "tokens_in")
    d_tok_out = _delta(t_after, t_before, "tokens_out")

    passed_cases = sum(1 for r in results if r["passed"])
    metrics: dict = {
        "pass_rate": round(passed_cases / len(cases), 4) if cases else None,
        "faq_zero_token": faq_max_tokens,
        "hot_cache_p95_ms": p95(replay_ms),
        "overall_p95_ms": p95(all_ms),
        "cache_hit_rate": round(replay_hits / replay_total, 4) if replay_total else None,
        "trace_completeness": round(trace_ok / trace_expected, 4) if trace_expected else None,
        "avg_micro_per_request": round(d_micro / d_req, 1) if d_req else None,
        "avg_micro_per_llm_call": round(d_micro / d_llm, 1) if d_llm else None,
        "llm_error_rate": round(d_err / d_llm, 4) if d_llm else 0.0,
        "total_tokens": int(total_tokens),
        "cost_yuan": round(d_micro / 1_000_000, 6),
    }
    extra = {
        "base": client.base,
        "health": health,
        "run_tag": run_tag,
        "duration_s": duration_s,
        "delta": {"requests": d_req, "llm_calls": d_llm, "llm_errors": d_err, "micro": d_micro,
                  "tokens_in": d_tok_in, "tokens_out": d_tok_out},
        "cases_total": len(cases), "cases_passed": passed_cases,
        "failures": failures_summary,
        "llm_mode": health.get("llm_mode"),
    }
    return metrics, results, extra


# ------------------------------------------------------------------ 报告 / 历史
def render_report(baseline: dict, *, mode: str, set_name: str, metrics: dict, gate_rows: list[dict],
                  passed: bool, case_results: list[dict] | None = None, extra: dict | None = None,
                  overrides: list[str] | None = None) -> str:
    lines: list[str] = []
    sep = "=" * 78
    lines.append(sep)
    lines.append(f"评测门禁报告  {time.strftime('%Y-%m-%d %H:%M:%S')}  mode={mode}  set={set_name}  "
                 f"baseline={baseline.get('version')}  model={baseline.get('model')}")
    if extra:
        lines.append(f"目标服务 {extra.get('base')}  llm_mode={extra.get('llm_mode')}  "
                     f"用例 {extra.get('cases_passed')}/{extra.get('cases_total')} 通过  耗时 {extra.get('duration_s')}s")
    if overrides:
        lines.append("阈值覆盖（--override）：" + "，".join(overrides))
    lines.append(sep)
    lines.append("【1】门禁判定（阈值来自 baseline.json thresholds）")
    lines.append(f"{'指标':28s}{'实测':>12s}  {'规则':>12s}  {'结果':6s}  说明")
    for r in gate_rows:
        val = "-" if r["value"] is None else r["value"]
        mark = "PASS" if r["ok"] else "FAIL"
        lines.append(f"{r['metric']:28s}{str(val):>12s}  {r['rule']:>12s}  {mark:6s}  {r['why'] or r['desc']}")
    lines.append(f"→ 门禁结论：{'通过（exit 0）' if passed else '阻断（exit 1）'}")
    if extra:
        d = extra["delta"]
        lines.append("")
        lines.append("【2】本轮成本增量（/v1/cost 前后差值；示例价目表，不是真实报价）")
        lines.append(f"  requests +{d['requests']:.0f}  llm_calls +{d['llm_calls']:.0f}  llm_errors +{d['llm_errors']:.0f}  "
                     f"tokens_in +{d['tokens_in']:.0f}  tokens_out +{d['tokens_out']:.0f}  "
                     f"micro +{d['micro']:.0f}（¥{d['micro'] / 1_000_000:.6f}）")
    if case_results:
        lines.append("")
        lines.append("【3】逐条结果")
        lines.append(f"{'id':5s} {'category':18s} {'src':12s} {'ms':>8s} {'tok':>6s} 结果  失败原因")
        for r in case_results:
            mark = "PASS" if r["passed"] else "FAIL"
            lines.append(f"{r['id']:5s} {str(r['category']):18s} {str(r['source']):12s} {str(r['ms']):>8s} "
                         f"{str(r['tokens']):>6s} {mark:5s} {'；'.join(r['failures'])}")
    if extra and extra.get("failures"):
        lines.append("")
        lines.append("【4】失败明细（哪一问、期望什么、实际什么）")
        for f in extra["failures"]:
            lines.append("  - " + f)
    rec = baseline.get("recorded") or {}
    if rec:
        lines.append("")
        lines.append("【5】历史基线留档（不参与本次 live 判定，只做趋势参照）")
        if "chat_stream" in rec:
            w = rec["chat_stream"]
            lines.append(f"  对话服务压测（{w.get('date')}）：{w.get('concurrency')} 并发 成功 {w.get('success')}/{w.get('concurrency')} "
                         f"ttft_p50={w.get('ttft_p50_ms')}ms ttft_p95={w.get('ttft_p95_ms')}ms "
                         f"平均输出 {w.get('avg_output_tokens')} tokens")
        if "api_load" in rec:
            w = rec["api_load"]
            hot = w.get("hot_cache", {})
            lines.append(f"  API 压测（{w.get('date')}，sim 模型 100 并发）：热缓存 p50={hot.get('p50_ms')}ms "
                         f"p95={hot.get('p95_ms')}ms 错误 {hot.get('errors')} 模型调用 {hot.get('model_calls')} 次")
        if "api_cost" in rec:
            w = rec["api_cost"]
            lines.append(f"  API 成本记录（{w.get('date')}）：avg_micro_per_request={w.get('avg_micro_per_request')} "
                         f"http_p95={w.get('http_p95_ms')}ms llm_p95={w.get('llm_p95_ms')}ms")
    lines.append(sep)
    return "\n".join(lines) + "\n"


def append_history(*, run_tag: str, set_name: str, mode: str, baseline_version: str, passed: bool,
                   metrics: dict, duration_s: float, failures: str) -> None:
    if not HISTORY_PATH.exists():
        HISTORY_PATH.write_text(",".join(HISTORY_FIELDS) + "\n", encoding="utf-8")
    row = {
        "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
        "run_tag": run_tag,
        "set": set_name,
        "mode": mode,
        "baseline_version": baseline_version,
        "passed": "true" if passed else "false",
        "pass_rate": metrics.get("pass_rate"),
        "faq_zero_token": metrics.get("faq_zero_token"),
        "hot_cache_p95_ms": metrics.get("hot_cache_p95_ms"),
        "overall_p95_ms": metrics.get("overall_p95_ms"),
        "cache_hit_rate": metrics.get("cache_hit_rate"),
        "trace_completeness": metrics.get("trace_completeness"),
        "avg_micro_per_request": metrics.get("avg_micro_per_request"),
        "avg_micro_per_llm_call": metrics.get("avg_micro_per_llm_call"),
        "llm_error_rate": metrics.get("llm_error_rate"),
        "total_tokens": metrics.get("total_tokens"),
        "cost_yuan": metrics.get("cost_yuan"),
        "duration_s": duration_s,
        "failures": failures[:500],
    }
    with HISTORY_PATH.open("a", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=HISTORY_FIELDS)
        w.writerow({k: ("" if row.get(k) is None else row.get(k)) for k in HISTORY_FIELDS})


def update_baseline_last_accepted(baseline: dict, set_name: str, metrics: dict) -> None:
    """棘轮：只有门禁通过时调用，把本轮指标写入 last_accepted（下次可比对是否变好）。"""
    baseline["last_accepted"] = {
        "date": time.strftime("%Y-%m-%d"),
        "set": set_name,
        "metrics": {k: v for k, v in metrics.items() if k in (
            "pass_rate", "avg_micro_per_request", "avg_micro_per_llm_call", "overall_p95_ms",
            "hot_cache_p95_ms", "cache_hit_rate", "trace_completeness")},
    }
    backup = BASELINE_PATH.with_suffix(".json.bak")
    if BASELINE_PATH.exists() and not backup.exists():
        backup.write_text(BASELINE_PATH.read_text(encoding="utf-8"), encoding="utf-8")
    BASELINE_PATH.write_text(json.dumps(baseline, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


# ------------------------------------------------------------------ 入口
def run(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="评测门禁（Eval-Loop 的判定 + 门禁动作）")
    ap.add_argument("--set", choices=sorted(SET_PATHS), default="minimal", help="评测集：minimal=20 条日常，full=50 条发布前")
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--dry-run", action="store_true", help="只校验基线与评测集格式，不联网、不花钱")
    g.add_argument("--real", action="store_true", help="真跑评测集（会调用真实模型，产生 Token 费用）")
    g.add_argument("--metrics-json", default=None, help="离线模式：读一个已采集的指标 JSON 判门禁")
    ap.add_argument("--base", default=os.getenv("EVAL_BASE", "http://127.0.0.1:8123"), help="被测服务地址")
    ap.add_argument("--override", action="append", default=[], help="临时改阈值 metric.min|max=value，可多次")
    ap.add_argument("--update-baseline", action="store_true", help="通过时把本轮指标写入 baseline.last_accepted")
    ap.add_argument("--timeout", type=float, default=60.0)
    args = ap.parse_args(argv)

    if not (args.dry_run or args.real or args.metrics_json):
        ap.error("必须指定 --dry-run / --real / --metrics-json 之一")

    try:
        baseline = load_baseline()
        thresholds = json.loads(json.dumps(baseline.get("thresholds", {})))   # 深拷贝
        overrides = apply_overrides(thresholds, args.override)
        cases, set_errs = load_eval_set(SET_PATHS[args.set], SET_EXPECTED_COUNT[args.set])

        if args.dry_run:
            print(f"[eval_gate] dry-run：基线 version={baseline.get('version')} thresholds={len(thresholds)} 条；"
                  f"评测集 {args.set}：{len(cases)} 条，格式错误 {len(set_errs)} 个")
            cats: dict[str, int] = {}
            for c in cases:
                cats[c.get("category", "?")] = cats.get(c.get("category", "?"), 0) + 1
            print("[eval_gate] 分类分布：" + "，".join(f"{k}={v}" for k, v in sorted(cats.items())))
            if set_errs:
                print("[eval_gate] 评测集校验失败：")
                for e in set_errs:
                    print("  - " + e)
                return EXIT_ERROR
            print("[eval_gate] 阈值：" + "，".join(
                f"{k}({('min=' + str(v['min'])) if 'min' in v else ('max=' + str(v['max']))})"
                for k, v in thresholds.items()))
            print("[eval_gate] dry-run 通过（未调用模型、未写 eval_history.csv）")
            return EXIT_PASS

        if args.metrics_json:
            p = Path(args.metrics_json)
            if not p.exists():
                raise GateScriptError(f"--metrics-json 文件不存在：{p}")
            metrics = json.loads(p.read_text(encoding="utf-8"))
            passed, gate_rows = evaluate_gate(metrics, thresholds)
            report = render_report(baseline, mode="metrics-json", set_name=args.set, metrics=metrics,
                                   gate_rows=gate_rows, passed=passed, overrides=overrides)
            REPORT_PATH.write_text(report, encoding="utf-8")
            print(report)
            append_history(run_tag=time.strftime("%H%M%S"), set_name=args.set, mode="metrics-json",
                           baseline_version=str(baseline.get("version")), passed=passed, metrics=metrics,
                           duration_s=0.0, failures="; ".join(r["why"] for r in gate_rows if not r["ok"]))
            return EXIT_PASS if passed else EXIT_BLOCK

        # --real
        if set_errs:
            print("[eval_gate] 评测集校验失败，拒绝真跑：")
            for e in set_errs:
                print("  - " + e)
            return EXIT_ERROR
        run_tag = time.strftime("%H%M%S")
        client = ApiClient(args.base, timeout=args.timeout)
        metrics, case_results, extra = run_suite(client, cases, run_tag)
        passed, gate_rows = evaluate_gate(metrics, thresholds)
        report = render_report(baseline, mode="real", set_name=args.set, metrics=metrics, gate_rows=gate_rows,
                               passed=passed, case_results=case_results, extra=extra, overrides=overrides)
        REPORT_PATH.write_text(report, encoding="utf-8")
        print(report)
        append_history(run_tag=run_tag, set_name=args.set, mode="real",
                       baseline_version=str(baseline.get("version")), passed=passed, metrics=metrics,
                       duration_s=float(extra.get("duration_s") or 0.0),
                       failures="; ".join(extra.get("failures") or []) or
                                "; ".join(r["why"] for r in gate_rows if not r["ok"]))
        if passed and args.update_baseline:
            update_baseline_last_accepted(baseline, args.set, metrics)
            print("[eval_gate] 已把本轮指标写入 baseline.json 的 last_accepted（棘轮）")
        return EXIT_PASS if passed else EXIT_BLOCK
    except GateScriptError as e:
        print(f"[eval_gate] 脚本异常（exit 2）：{e}")
        return EXIT_ERROR


def main(argv: list[str] | None = None) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        try:
            sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass
    return run(argv)


if __name__ == "__main__":
    sys.exit(main())
