"""可观测与成本：自建埋点模块（Span / 指标 / 直方图 / 成本账 / Prometheus 文本 / 看板聚合）。

结构：
- 三支柱：JSONL 明细（obs_spans.jsonl）+ Redis 聚合（计数器 / 直方图桶 / 成本账）+ /v1/metrics（Prometheus 文本）
- 五层：http.request（网关）→ ask / task（编排）→ gen_ai.chat（模型）→ tool（任务里的工具步）
- 成本：输入 / 输出分开计价，单位 μ元（1e-6 元）整数，模型 / 功能 / 用户 / 时间四维 + Top 请求 ZSET
- 不引入新依赖（只用 redis 客户端 + 标准库）；OBS_ENABLED 未开时 Span 与各 record_* 全是空操作

价格说明：PRICES 是「示例价目表」（元 / 百万 token），只为演示算法与看板，不是 DeepSeek 报价；
真实落地时把官方价目表填进来，并按 price_version 版本化，历史成本可用原始 tokens 重算。
"""

from __future__ import annotations

import contextvars
import json
import math
import os
import re
import threading
import time
import uuid
from pathlib import Path

MODEL = "deepseek-flash"
NS = "obs:"

# 示例价目表（元 / 百万 tokens；不是报价）
PRICE_VERSION = "demo-2026-12"
PRICES = {"input_per_m": 0.5, "output_per_m": 2.0, "cached_input_per_m": 0.1}

# 直方图桶边界（毫秒）：按 LLM 量级设，别用普通 Web 的 10/50/100
BUCKETS_MS = [10, 25, 50, 100, 200, 400, 800, 1500, 3000, 6000, 15000, 30000]

# 这些路径不打点：看板自身轮询、健康检查、指标导出本身
_SKIP_PREFIXES = ("/ui", "/v1/metrics", "/v1/cost", "/v1/traces", "/v1/stats", "/v1/cache", "/health",
                  "/docs", "/redoc", "/openapi.json", "/favicon")
_SKIP_EXACT = ("/",)

_trace_id: contextvars.ContextVar[str | None] = contextvars.ContextVar("obs_trace_id", default=None)
_current_span: contextvars.ContextVar["Span | None"] = contextvars.ContextVar("obs_span", default=None)
_write_lock = threading.Lock()


# ------------------------------------------------------------------ 基础
def enabled() -> bool:
    return os.getenv("OBS_ENABLED", "").strip().lower() in ("1", "true", "yes", "on")


def data_dir() -> Path:
    d = Path(os.getenv("OBS_DATA_DIR", "."))
    d.mkdir(parents=True, exist_ok=True)
    return d


def spans_file() -> Path:
    return data_dir() / "obs_spans.jsonl"


def today() -> str:
    return time.strftime("%Y-%m-%d")


def current_trace() -> str | None:
    return _trace_id.get()


def new_trace_id() -> str:
    return uuid.uuid4().hex


def start_trace(tid: str | None = None):
    return _trace_id.set(tid or new_trace_id())


def end_trace(tok) -> None:
    try:
        _trace_id.reset(tok)
    except Exception:
        pass


def normalize_route(path: str) -> str:
    """把 /v1/tasks/t-9068d708b5 归一成 /v1/tasks/{id}（不然轨迹标签基数爆炸）；/v1/traces/{trace_id} 同理。"""
    m = re.match(r"^/v1/(tasks|traces)/[^/]+$", path)
    if m:
        return f"/v1/{m.group(1)}/{{id}}"
    return path


def is_skipped_path(path: str) -> bool:
    if path in _SKIP_EXACT:
        return True
    return any(path.startswith(p) for p in _SKIP_PREFIXES)


def cost_micro(in_tok: int, out_tok: int) -> int:
    """输入 / 输出分开计价，返回 μ元 整数：tokens × (元/百万) = μ元。"""
    return int(round(in_tok * PRICES["input_per_m"] + out_tok * PRICES["output_per_m"]))


def micro_to_yuan(micro: int) -> float:
    return round(micro / 1_000_000, 6)


# ------------------------------------------------------------------ Span / Trace（JSONL 明细）
class Span:
    """一次操作的 span：进上下文 → 退出时写一行 JSONL（含 trace_id / span_id / parent_id）。"""

    def __init__(self, name: str, **attrs):
        self.name = name
        self.trace_id = _trace_id.get() or new_trace_id()
        parent = _current_span.get()
        self.parent_id = parent.id if parent is not None else None
        self.id = uuid.uuid4().hex[:8]
        self.attrs: dict = {k: v for k, v in attrs.items() if v is not None}
        self.t0 = time.perf_counter()
        self.status = "ok"
        self.error: str | None = None
        self._tok = None

    async def __aenter__(self) -> "Span":
        self._tok = _current_span.set(self)
        return self

    async def __aexit__(self, et, ev, tb) -> bool:
        if et is not None:
            self.status = "error"
            self.error = f"{et.__name__}: {str(ev)[:160]}"
        d = {k: v for k, v in self.attrs.items() if k not in ("in_tokens", "out_tokens")}
        if "in_tokens" in self.attrs:
            d["gen_ai.usage.input_tokens"] = self.attrs["in_tokens"]
        if "out_tokens" in self.attrs:
            d["gen_ai.usage.output_tokens"] = self.attrs["out_tokens"]
        rec = {
            "ts": round(time.time(), 3),
            "trace_id": self.trace_id,
            "span_id": self.id,
            "parent_id": self.parent_id,
            "name": self.name,
            "status": self.status,
            "duration_ms": round((time.perf_counter() - self.t0) * 1000, 1),
            **d,
        }
        if self.error:
            rec["error"] = self.error
        try:
            _current_span.reset(self._tok)
        except Exception:
            pass
        if enabled():
            append_span(rec)
        return False


def append_span(rec: dict) -> None:
    line = json.dumps(rec, ensure_ascii=False)
    with _write_lock:
        with open(spans_file(), "a", encoding="utf-8") as f:
            f.write(line + "\n")


def read_trace(trace_id: str) -> dict:
    f = spans_file()
    spans: list[dict] = []
    if f.exists():
        with _write_lock:
            with open(f, "r", encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        r = json.loads(line)
                    except Exception:
                        continue
                    if r.get("trace_id") == trace_id:
                        spans.append(r)
    spans.sort(key=lambda r: (r.get("ts", 0), r.get("duration_ms", 0)))
    return {"trace_id": trace_id, "spans": spans, "count": len(spans)}


# ------------------------------------------------------------------ 指标 / 直方图 / 成本账
def _hist_ops(pipe, key: str, ms: float) -> None:
    """累积桶：值 ≤ le 的桶都 +1；再记 +Inf / count / sum。"""
    for le in BUCKETS_MS:
        if ms <= le:
            pipe.hincrby(key, f"le:{le}", 1)
    pipe.hincrby(key, "le:+Inf", 1)
    pipe.hincrby(key, "count", 1)
    pipe.hincrbyfloat(key, "sum", round(ms, 1))


async def _safe_exec(pipe) -> None:
    try:
        await pipe.execute()
    except Exception:
        pass  # 埋点失败绝不能影响主流程


async def record_http(redis, *, route: str, status: int, ms: float, trace_id: str | None = None,
                      user: str | None = None) -> None:
    if not enabled():
        return
    day = today()
    pipe = redis.pipeline(transaction=False)
    pipe.hincrby(f"{NS}m:counters", f"http_req|{route}|{status}", 1)
    pipe.hincrby(f"{NS}day:{day}", "requests", 1)
    if status >= 500:
        pipe.hincrby(f"{NS}day:{day}", "errors_5xx", 1)
    elif status >= 400:
        pipe.hincrby(f"{NS}day:{day}", "errors_4xx", 1)
        if status == 429:
            pipe.hincrby(f"{NS}day:{day}", "rate_limited", 1)
            pipe.hincrby(f"{NS}m:counters", "rate_limited", 1)
    if trace_id:
        tk = f"{NS}trace:{trace_id}"
        pipe.hset(tk, mapping={"trace_id": trace_id, "ts": f"{time.time():.3f}", "route": route,
                               "status": str(status), "ms": f"{ms:.1f}"})
        pipe.expire(tk, 7 * 86400)
        if user:
            pipe.hset(tk, "user", user)
    if user:
        pipe.pfadd(f"{NS}day:{day}:hll", user)
    _hist_ops(pipe, f"{NS}h:http_ms", ms)
    await _safe_exec(pipe)


async def record_llm_usage(redis, *, user: str, feature: str, in_tok: int, out_tok: int, ms: float,
                           ok: bool = True, model: str = MODEL) -> None:
    if not enabled():
        return
    day = today()
    hour = time.strftime("%H")
    micro = cost_micro(in_tok, out_tok)
    tid = _trace_id.get()
    pipe = redis.pipeline(transaction=False)

    # 1) Prometheus 计数器
    c = f"{NS}m:counters"
    pipe.hincrby(c, "llm_calls", 1)
    pipe.hincrby(c, "llm_tokens_in", in_tok)
    pipe.hincrby(c, "llm_tokens_out", out_tok)
    if not ok:
        pipe.hincrby(c, "llm_errors", 1)

    # 2) 当日总账
    dh = f"{NS}day:{day}"
    pipe.hincrby(dh, "llm_calls", 1)
    pipe.hincrby(dh, "tokens_in", in_tok)
    pipe.hincrby(dh, "tokens_out", out_tok)
    pipe.hincrby(dh, "micro", micro)
    if not ok:
        pipe.hincrby(dh, "llm_errors", 1)

    # 3) 四维聚合：模型 / 功能 / 用户（时间就是 day / hour 键）
    base = f"{NS}cost:{day}"
    for dim, val in (("model", model), ("feature", feature or "-"), ("user", user or "-")):
        k = f"{base}:{dim}:{val}"
        pipe.hincrby(k, "micro", micro)
        pipe.hincrby(k, "in", in_tok)
        pipe.hincrby(k, "out", out_tok)
        pipe.hincrby(k, "calls", 1)
    pipe.hincrby(f"{NS}hourly:cost:{day}", hour, micro)
    pipe.hincrby(f"{NS}hourly:calls:{day}", hour, 1)
    pipe.hincrby(f"{NS}hourly:tokens:{day}", hour, in_tok + out_tok)

    # 4) 单次成本 Top 榜（ZSET，只留最贵的 200 条）
    ev = {"ts": round(time.time(), 3), "trace_id": tid, "user": user, "feature": feature,
          "in": in_tok, "out": out_tok, "micro": micro}
    pipe.zadd(f"{NS}cost:events", {json.dumps(ev, ensure_ascii=False): micro})
    pipe.zremrangebyrank(f"{NS}cost:events", 0, -201)

    # 5) trace 摘要回写
    if tid:
        tk = f"{NS}trace:{tid}"
        pipe.hincrby(tk, "tokens_in", in_tok)
        pipe.hincrby(tk, "tokens_out", out_tok)
        pipe.hincrby(tk, "micro", micro)
        pipe.hset(tk, mapping={"user": user or "-", "feature": feature or "-"})
        pipe.expire(tk, 7 * 86400)

    # 6) 模型延迟直方图
    _hist_ops(pipe, f"{NS}h:llm_ms", ms)
    await _safe_exec(pipe)


async def record_cache(redis, hit: bool) -> None:
    if not enabled():
        return
    day = today()
    pipe = redis.pipeline(transaction=False)
    name = "cache_hits" if hit else "cache_misses"
    pipe.hincrby(f"{NS}m:counters", name, 1)
    pipe.hincrby(f"{NS}day:{day}", name, 1)
    await _safe_exec(pipe)


async def record_shortcircuit(redis) -> None:
    if not enabled():
        return
    pipe = redis.pipeline(transaction=False)
    pipe.hincrby(f"{NS}m:counters", "shortcircuits", 1)
    pipe.hincrby(f"{NS}day:{today()}", "shortcircuits", 1)
    await _safe_exec(pipe)


async def record_task(redis, event: str) -> None:
    """event: submitted | done | failed"""
    if not enabled():
        return
    pipe = redis.pipeline(transaction=False)
    pipe.hincrby(f"{NS}m:counters", f"tasks_{event}", 1)
    pipe.hincrby(f"{NS}day:{today()}", f"tasks_{event}", 1)
    await _safe_exec(pipe)


async def touch_user(redis, user: str) -> None:
    if not enabled() or not user:
        return
    try:
        await redis.pfadd(f"{NS}day:{today()}:hll", user)
    except Exception:
        pass


# ------------------------------------------------------------------ 直方图 → 分位数 / Prometheus
def _buckets_from_hash(h: dict) -> dict[str, int]:
    out: dict[str, int] = {}
    if not h:
        return out
    for k, v in h.items():
        if k.startswith("le:"):
            out[k[3:]] = int(float(v))
    return out


def quantile_from_buckets(buckets: dict[str, int], q: float) -> float | None:
    """在累积桶上做线性插值求分位数（和 Prometheus histogram_quantile 同思路）。"""
    if not buckets:
        return None
    total = buckets.get("+Inf", 0)
    if total <= 0:
        return None
    rank = q * total
    prev_le, prev_cum = 0.0, 0
    finite = sorted((int(float(le)), cnt) for le, cnt in buckets.items() if le != "+Inf")
    for le, cum in finite:
        if cum >= rank:
            if cum == prev_cum:
                return float(le)
            frac = (rank - prev_cum) / (cum - prev_cum)
            return round(prev_le + (le - prev_le) * frac, 1)
        prev_le, prev_cum = float(le), cum
    return prev_le if prev_le else None


def _latency_block(h: dict) -> dict:
    buckets = _buckets_from_hash(h)
    count = int(float(h.get("count", 0))) if h else 0
    total_ms = float(h.get("sum", 0)) if h else 0.0
    return {
        "count": count,
        "avg_ms": round(total_ms / count, 1) if count else None,
        "p50": quantile_from_buckets(buckets, 0.50),
        "p95": quantile_from_buckets(buckets, 0.95),
        "p99": quantile_from_buckets(buckets, 0.99),
        "buckets": buckets,
    }


def _prom_hist(name: str, help_text: str, h: dict, labels: str = "") -> list[str]:
    out = [f"# HELP {name} {help_text}", f"# TYPE {name} histogram"]
    if not h:
        return out
    buckets = _buckets_from_hash(h)
    for le in sorted(buckets, key=lambda x: (x == "+Inf", float(x) if x != "+Inf" else 0)):
        out.append(f'{name}_bucket{{{labels}le="{le}"}} {buckets[le]}')
    out.append(f"{name}_sum{{{labels.rstrip(',')}}} {float(h.get('sum', 0)):.1f}")
    out.append(f"{name}_count{{{labels.rstrip(',')}}} {int(float(h.get('count', 0)))}")
    return out


def _counter_rows(counters: dict) -> list[str]:
    out: list[str] = []
    http_rows: list[tuple[str, str, int]] = []
    get = lambda k: int(float(counters.get(k, 0) or 0))
    for k, v in counters.items():
        if not k.startswith("http_req|"):
            continue
        _, route, status = k.split("|", 2)
        http_rows.append((route, status, int(float(v))))
    out += ["# HELP obs_http_requests_total HTTP 请求数（网关层，按路由模板与状态码）",
            "# TYPE obs_http_requests_total counter"]
    for route, status, n in sorted(http_rows):
        out.append(f'obs_http_requests_total{{route="{route}",status="{status}"}} {n}')
    pairs = [
        ("obs_cache_hits_total", "counter", "缓存命中次数（Redis 缓存）", get("cache_hits")),
        ("obs_cache_misses_total", "counter", "缓存未命中次数", get("cache_misses")),
        ("obs_shortcircuits_total", "counter", "规则短路次数（未调用模型直接返回）", get("shortcircuits")),
        ("obs_llm_calls_total", "counter", "模型调用次数", get("llm_calls")),
        ("obs_llm_errors_total", "counter", "模型调用失败次数", get("llm_errors")),
        ("obs_rate_limited_total", "counter", "限流 429 次数", get("rate_limited")),
    ]
    for name, typ, help_text, val in pairs:
        out += [f"# HELP {name} {help_text}", f"# TYPE {name} {typ}", f"{name} {val}"]
    out += ['# HELP obs_llm_tokens_total 模型 token 数（按输入 / 输出）', "# TYPE obs_llm_tokens_total counter",
            f'obs_llm_tokens_total{{model="{MODEL}",type="input"}} {get("llm_tokens_in")}',
            f'obs_llm_tokens_total{{model="{MODEL}",type="output"}} {get("llm_tokens_out")}']
    out += ["# HELP obs_tasks_total 异步任务数（按状态）", "# TYPE obs_tasks_total counter",
            f'obs_tasks_total{{state="submitted"}} {get("tasks_submitted")}',
            f'obs_tasks_total{{state="done"}} {get("tasks_done")}',
            f'obs_tasks_total{{state="failed"}} {get("tasks_failed")}']
    out += ['# HELP obs_cost_micro_total 成本（μ元，1e-6 元）', "# TYPE obs_cost_micro_total counter",
            f'obs_cost_micro_total{{model="{MODEL}",price_version="{PRICE_VERSION}"}} '
            f'{int(float(counters.get("_micro", 0) or 0))}']
    return out


async def render_prometheus(redis, app_state) -> str:
    """输出 Prometheus 文本格式（自建也可以被 Grafana / 抓取器直接抓）。"""
    counters = await redis.hgetall(f"{NS}m:counters") or {}
    day = await redis.hgetall(f"{NS}day:{today()}") or {}
    counters = dict(counters)
    counters["_micro"] = day.get("micro", 0)
    lines = _counter_rows(counters)
    lines += _prom_hist("obs_http_latency_ms", "HTTP 端到端耗时（毫秒，网关层）",
                        await redis.hgetall(f"{NS}h:http_ms") or {})
    lines += _prom_hist("obs_llm_latency_ms", "模型调用耗时（毫秒，模型层）",
                        await redis.hgetall(f"{NS}h:llm_ms") or {}, labels=f'model="{MODEL}",')
    q = getattr(app_state, "queue", None)
    settings = getattr(app_state, "settings", None)
    qsize = q.qsize() if q is not None else 0
    qmax = getattr(settings, "queue_max", 0)
    lines += ["# HELP obs_queue_size 任务队列当前长度", "# TYPE obs_queue_size gauge", f"obs_queue_size {qsize}",
              "# HELP obs_queue_max 任务队列上限", "# TYPE obs_queue_max gauge", f"obs_queue_max {qmax}",
              "# HELP obs_model_concurrency_peak 模型并发峰值", "# TYPE obs_model_concurrency_peak gauge"]
    peak = await redis.get("api:stats:model_concurrency_peak") or 0
    lines.append(f"obs_model_concurrency_peak {int(float(peak))}")
    hits = int(float((await redis.hget(f"{NS}day:{today()}", "cache_hits")) or 0))
    misses = int(float((await redis.hget(f"{NS}day:{today()}", "cache_misses")) or 0))
    ratio = round(hits / (hits + misses), 4) if (hits + misses) else 0.0
    lines += ["# HELP obs_cache_hit_ratio 缓存命中率", "# TYPE obs_cache_hit_ratio gauge",
              f"obs_cache_hit_ratio {ratio}"]
    return "\n".join(lines) + "\n"


# ------------------------------------------------------------------ 看板聚合（/v1/cost）
async def _dim_rows(redis, day: str, dim: str) -> list[dict]:
    rows: list[dict] = []
    async for key in redis.scan_iter(match=f"{NS}cost:{day}:{dim}:*", count=200):
        h = await redis.hgetall(key) or {}
        if not h:
            continue
        val = key.split(f":{dim}:", 1)[1]
        rows.append({
            "key": val,
            "calls": int(float(h.get("calls", 0))),
            "in": int(float(h.get("in", 0))),
            "out": int(float(h.get("out", 0))),
            "micro": int(float(h.get("micro", 0))),
            "yuan": micro_to_yuan(int(float(h.get("micro", 0)))),
        })
    rows.sort(key=lambda r: (-r["micro"], -r["calls"]))
    return rows


async def build_cost_snapshot(redis, app_state) -> dict:
    day = today()
    dh = await redis.hgetall(f"{NS}day:{day}") or {}
    g = lambda k: int(float(dh.get(k, 0) or 0))
    requests, hits, misses = g("requests"), g("cache_hits"), g("cache_misses")
    micro = g("micro")
    try:
        active_users = int(await redis.pfcount(f"{NS}day:{day}:hll"))
    except Exception:
        active_users = 0

    hourly_cost, hourly_calls, hourly_tokens = [], [], []
    hc = await redis.hgetall(f"{NS}hourly:cost:{day}") or {}
    hca = await redis.hgetall(f"{NS}hourly:calls:{day}") or {}
    ht = await redis.hgetall(f"{NS}hourly:tokens:{day}") or {}
    hours = [f"{i:02d}" for i in range(24)]
    for hh in hours:
        hourly_cost.append(round(int(float(hc.get(hh, 0))) / 1_000_000, 6))
        hourly_calls.append(int(float(hca.get(hh, 0))))
        hourly_tokens.append(int(float(ht.get(hh, 0))))

    by_model = await _dim_rows(redis, day, "model")
    by_feature = await _dim_rows(redis, day, "feature")
    by_user = (await _dim_rows(redis, day, "user"))[:10]

    top_requests = []
    try:
        raw = await redis.zrevrange(f"{NS}cost:events", 0, 9, withscores=True)
        for member, score in raw:
            try:
                ev = json.loads(member)
            except Exception:
                continue
            ev["micro"] = int(score)
            ev["yuan"] = micro_to_yuan(int(score))
            top_requests.append(ev)
    except Exception:
        pass

    http_lat = _latency_block(await redis.hgetall(f"{NS}h:http_ms") or {})
    llm_lat = _latency_block(await redis.hgetall(f"{NS}h:llm_ms") or {})

    hit_rate = round(hits / (hits + misses), 4) if (hits + misses) else None
    err5 = g("errors_5xx")
    err4 = g("errors_4xx")
    err_rate = round((err5 + err4) / requests, 4) if requests else 0.0
    alerts: list[dict] = []
    if err_rate > 0.01:
        alerts.append({"level": "P2", "title": "错误率偏高", "detail": f"4xx+5xx 占比 {err_rate:.1%}（> 1%）"})
    if http_lat["p95"] is not None and http_lat["p95"] > 3000:
        alerts.append({"level": "P2", "title": "P95 延迟偏高", "detail": f"HTTP P95 = {http_lat['p95']} ms（> 3000 ms）"})
    if check_budget_exceeded(micro):
        alerts.append({"level": "P1", "title": "日成本超预算", "detail": f"今日成本 ¥{micro_to_yuan(micro):.4f}，超过示例预算"})
    if hit_rate is not None and hit_rate < 0.1 and (hits + misses) >= 10:
        alerts.append({"level": "P3", "title": "缓存命中率偏低", "detail": f"命中率 {hit_rate:.1%}（长尾流量时正常，重点看趋势）"})

    return {
        "day": day,
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "model": MODEL,
        "price_version": PRICE_VERSION,
        "prices": PRICES,
        "totals": {
            "requests": requests,
            "llm_calls": g("llm_calls"),
            "llm_errors": g("llm_errors"),
            "tokens_in": g("tokens_in"),
            "tokens_out": g("tokens_out"),
            "micro": micro,
            "yuan": micro_to_yuan(micro),
            "cache_hits": hits,
            "cache_misses": misses,
            "hit_rate": hit_rate,
            "shortcircuits": g("shortcircuits"),
            "errors_5xx": err5,
            "errors_4xx": err4,
            "rate_limited": g("rate_limited"),
            "tasks_submitted": g("tasks_submitted"),
            "tasks_done": g("tasks_done"),
            "tasks_failed": g("tasks_failed"),
            "active_users": active_users,
            "avg_micro_per_request": round(micro / requests, 1) if requests else None,
            "avg_micro_per_llm_call": round(micro / g("llm_calls"), 1) if g("llm_calls") else None,
            "err_rate": err_rate,
        },
        "by_model": by_model,
        "by_feature": by_feature,
        "by_user": by_user,
        "hourly": {"hours": hours, "cost_yuan": hourly_cost, "calls": hourly_calls, "tokens": hourly_tokens},
        "latency": {"http": http_lat, "llm": llm_lat},
        "top_requests": top_requests,
        "alerts": alerts,
        "queue": {"size": (getattr(app_state, "queue", None).qsize() if getattr(app_state, "queue", None) else 0)},
        "obs_enabled": enabled(),
    }


def check_budget_exceeded(micro: int) -> bool:
    try:
        budget_yuan = float(os.getenv("OBS_DAILY_BUDGET_YUAN", "5"))
    except Exception:
        budget_yuan = 5.0
    return micro / 1_000_000 > budget_yuan
