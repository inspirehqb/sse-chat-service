"""CMDCReport Agent API：把 Agent 能力包成可上线的 HTTP 服务
（FastAPI + Redis + asyncio.Queue + JWT）。

主要能力：
1. 异步任务队列：asyncio.Queue + worker 池，长任务（多步 Agent）提交即返回 task_id
2. Redis 缓存：热门问答（按作用域隔离：公共题共享、个人题按用户隔离）、任务状态、TTL
3. 限流 + JWT 鉴权：按用户固定窗口计数，超限 429 + Retry-After
4. 请求 ID + 幂等：(user, request_id) 只执行一次，重复请求回放上次结果
5. 压测支撑：模型并发上限（asyncio.Semaphore）保护下游 + 计数器给压测看命中率

Redis 接入：设了 REDIS_URL 就用真 redis（redis.asyncio），没设就用 fakeredis 的同接口内存实现
（业务代码零改动，换环境变量即可）。REDIS_URL 配了但连不上时启动期自动退回进程内实现。

模型：LLM_MODE=sim 用固定延迟的模拟模型（压测可复现），
LLM_MODE=real 走真实 deepseek-flash（只做少量端到端验证，不拿来打 100 并发）。

单独启动（真实模式）：
    set LLM_MODE=real && python -m uvicorn app:app --port 8123
    http://127.0.0.1:8123/docs
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import sys
import threading
import time
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import jwt
from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse
from pydantic import BaseModel, Field

# ---- 模型约束：只允许 deepseek-flash ----
MODEL = "deepseek-flash"
if os.getenv("LLM_MODEL", MODEL) != MODEL:
    raise SystemExit(f"只允许 {MODEL}；当前 LLM_MODEL={os.getenv('LLM_MODEL')}")


# ---- 可观测：统一走 obs 模块；找不到 obs.py 就用空操作桩，保证 API 一定能起 ----
class _NoopSpan:
    def __init__(self, *a, **k):
        self.attrs: dict = {}
        self.trace_id = ""

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False


class _NoopObs:
    Span = _NoopSpan

    @staticmethod
    def enabled() -> bool:
        return False

    @staticmethod
    def new_trace_id() -> str:
        return uuid.uuid4().hex

    @staticmethod
    def start_trace(tid=None):
        return None

    @staticmethod
    def end_trace(tok) -> None:
        return None

    @staticmethod
    def is_skipped_path(path: str) -> bool:
        return True

    @staticmethod
    def normalize_route(path: str) -> str:
        return path

    @staticmethod
    def current_trace() -> str | None:
        return None

    @staticmethod
    async def record_http(*a, **k):
        return None

    @staticmethod
    async def record_llm_usage(*a, **k):
        return None

    @staticmethod
    async def record_cache(*a, **k):
        return None

    @staticmethod
    async def record_shortcircuit(*a, **k):
        return None

    @staticmethod
    async def record_task(*a, **k):
        return None

    @staticmethod
    async def touch_user(*a, **k):
        return None


def _load_obs():
    try:
        import obs as _obs          # obs.py 与 app.py 同目录（services/api/）

        return _obs
    except Exception as e:  # 观测模块缺失/损坏不能让主服务起不来
        print(f"[obs] obs 未加载：{type(e).__name__}: {e}")
        return None


obs = _load_obs() or _NoopObs()

SYS_PROMPT = "你是 CMDCReport 数据上报平台的智能分析助手，回答简洁、给数字。"

# 个人数据题的关键词：命中就按「用户维度」隔离缓存（带权限的数据不能跨用户缓存）
PERSONAL_MARKERS = ("我的", "我被", "我负责", "账号被锁", "个人", "我提交")

# 降本手段 ③：规则短路——命中这些「不需要模型」的问题直接回模板，0 token
FAQ_RULES: list[tuple[tuple[str, ...], str]] = [
    (("你好", "您好", "hi", "hello", "在吗", "早上好", "下午好"),
     "你好，我是 CMDCReport 智能分析助手：可以查数据、解释统计口径、生成本周简报、检索漏洞公告。"),
    (("你是谁", "介绍一下你自己", "你能做什么", "有什么功能"),
     "我是 CMDCReport 智能分析助手：支持数据查询、统计口径解释、简报生成与漏洞公告检索，回答会给数字。"),
    (("怎么上报", "如何上报", "上报流程", "上报入口"),
     "上报流程：登录 CMDCReport → 进入「数据上报」→ 选择栏目与周期 → 填写并提交；提交后可在「我的上报」查看审核状态。"),
    (("联系谁", "客服", "技术支持", "找谁"),
     "平台使用问题请联系数据管理部值班群（分机 8021）；系统故障请提工单并附 request_id。"),
]


def _faq_answer(question: str) -> str | None:
    q = question.strip().lower()
    for keys, ans in FAQ_RULES:
        if any(k in q for k in keys):
            return ans
    return None


def _build_prompt(question: str, history: list[str] | None, trim: bool) -> str:
    """多轮上下文（消融实验用）：trim=True 时只留最近 2 轮 + 一段摘要占位。"""
    if not history:
        return question
    turns = [h.strip() for h in history if h and h.strip()]
    if not turns:
        return question
    if trim:
        keep = turns[-2:]
        older = turns[:-2]
        head = f"[前文摘要] 更早的 {len(older)} 轮共约 {sum(len(x) for x in older)} 字（已裁剪）" if older else ""
        ctx = "\n".join(([head] if head else []) + keep)
    else:
        ctx = "\n".join(turns)
    return f"以下是此前对话：\n{ctx}\n\n当前问题：{question}"

STAT_KEYS = [
    "requests", "llm_calls", "model_concurrency_peak",
    "cache_hits", "cache_misses", "rate_limited", "idem_replays",
    "task_submitted", "task_done", "task_rejected_queue_full", "errors",
]


@dataclass
class Settings:
    workers: int = 3               # 任务队列 worker 数
    queue_max: int = 100           # 队列上限（满了返回 503 + Retry-After）
    model_concurrency: int = 10    # 同时打模型的并发上限；0 = 不限制
    rate_limit: int = 20           # 每窗口每用户请求数
    rate_window: float = 10.0      # 窗口秒数
    cache_ttl: int = 300
    task_ttl: int = 3600
    idem_ttl: int = 600
    jwt_secret: str = "demo-secret-change-me-in-prod-2026"
    jwt_exp: int = 3600
    llm_mode: str = "sim"          # sim | real
    sim_latency: float = 0.2       # 模拟模型耗时（秒）
    sim_task_step: float = 0.2     # 模拟「工具步」耗时（秒）；任务总耗时 = sim_latency + sim_task_step
    log_access: bool = False


def _now() -> float:
    return time.time()


def _is_personal(question: str) -> bool:
    return any(m in question for m in PERSONAL_MARKERS)


def _qhash(text: str) -> str:
    return hashlib.sha1(text.strip().encode("utf-8")).hexdigest()[:16]


_redis_degraded = False


async def make_redis():
    """有 REDIS_URL 用真 Redis（redis.asyncio 走真 TCP），否则用 fakeredis（同接口内存实现）。

    protocol=2：redis-py 8 默认先发 HELLO 3 协商 RESP3，mini_redis 不支持 HELLO，
    显式锁 RESP2 省掉一次警告 + 回退（真 Redis 也支持 RESP2）。

    Redis 降级：REDIS_URL 配了但连不上（启动时 ping 失败）→ 不 crash，退回进程内 fakeredis 顶替，
    缓存 / 限流退化为单进程内存版；多 worker 之间不共享，Redis 恢复后要重启进程。
    """
    global _redis_degraded
    _redis_degraded = False
    url = os.getenv("REDIS_URL")
    if url:
        from redis.asyncio import Redis

        # 踩坑：redis-py 的 asyncio 连接池默认 max_connections=100，100 并发 × 每次请求 6 条命令
        # 会把池挤满、请求排队等连接（实测热缓存 P50 从 ~2ms 退化到几百 ms）。按并发量放大池子。
        client = Redis.from_url(
            url, decode_responses=True, protocol=2,
            max_connections=int(os.getenv("REDIS_MAX_CONNECTIONS", "500")),
            socket_connect_timeout=float(os.getenv("REDIS_CONNECT_TIMEOUT", "1.0")),
            socket_timeout=float(os.getenv("REDIS_SOCKET_TIMEOUT", "2.0")),
        )
        try:
            await client.ping()
            return client
        except Exception as e:
            _redis_degraded = True
            print(f"[api] Redis 不可用（{type(e).__name__}: {e}）→ 降级为进程内 fakeredis 顶替；"
                  f"缓存/限流仅本进程有效，Redis 恢复后请重启", flush=True)
            try:
                await client.aclose()
            except Exception:
                pass
    from fakeredis.aioredis import FakeRedis

    return FakeRedis(decode_responses=True)


def redis_backend() -> str:
    if _redis_degraded:
        return "fakeredis（Redis 不可用降级）"
    return "redis(REDIS_URL)" if os.getenv("REDIS_URL") else "fakeredis（内存顶替）"


# ---------------------------------------------------------------- 模型调用
_real_client = None
_real_client_lock = threading.Lock()


def _get_real_client():
    global _real_client
    if _real_client is None:
        with _real_client_lock:
            if _real_client is None:
                from openai import AsyncOpenAI

                key = os.getenv("LLM_API_KEY")
                if not key:
                    raise RuntimeError("LLM_API_KEY 未配置，无法走真实模型")
                _real_client = AsyncOpenAI(
                    api_key=key,
                    base_url=os.getenv("LLM_BASE_URL", "https://api.deepseek.com"),
                    timeout=60.0,
                )
    return _real_client


async def call_model(app: FastAPI, question: str, user: str, purpose: str = "ask", concise: bool = False):
    """一次模型调用（受 model_concurrency 信号量保护，计数器累加）。

    返回 (答案, 总 tokens, 输入 tokens, 输出 tokens)——输入/输出分开统计，成本才算得对。
    OBS_ENABLED=1 时额外：开 gen_ai.chat span、记直方图、按四维记成本账。
    """
    st = app.state
    s: Settings = st.settings
    t0 = time.perf_counter()
    in_tok = out_tok = 0
    ok = True
    async with st.model_sem:
        st.inflight += 1
        if st.inflight > st.peak:
            st.peak = st.inflight
            await st.redis.set("api:stats:model_concurrency_peak", st.inflight)
        try:
            async with obs.Span("gen_ai.chat", model=MODEL, feature=purpose, user=user, concise=concise) as sp:
                try:
                    if s.llm_mode == "real":
                        ans, tokens, in_tok, out_tok = await _real_call(question, user, purpose, concise)
                    else:
                        ans, tokens, in_tok, out_tok = await _sim_call(question, user, s.sim_latency, purpose)
                except Exception:
                    ok = False
                    raise
                finally:
                    sp.attrs.update({"in_tokens": in_tok, "out_tokens": out_tok, "attempt": 1})
        finally:
            st.inflight -= 1
            await obs.record_llm_usage(st.redis, user=user, feature=purpose, in_tok=in_tok,
                                       out_tok=out_tok, ms=(time.perf_counter() - t0) * 1000, ok=ok)
        await st.redis.incr("api:stats:llm_calls")
    return ans, tokens, in_tok, out_tok


async def _sim_call(question: str, user: str, latency: float, purpose: str) -> tuple[str, int, int, int]:
    await asyncio.sleep(latency)
    if _is_personal(question):
        return f"[sim] 仅 {user} 可见的个人结果：{question} → 已核对 {user} 的提交记录", 180, 110, 70
    return f"[sim] 公开答案：{question} → 见 CMDC 公告库（模拟模型，延迟 {latency:.2f}s）", 160, 100, 60


async def _real_call(question: str, user: str, purpose: str, concise: bool = False) -> tuple[str, int, int, int]:
    client = _get_real_client()
    sys_prompt = SYS_PROMPT + ("回答不超过 40 字。" if concise else "")
    kwargs: dict[str, Any] = {
        "model": MODEL,
        "messages": [
            {"role": "system", "content": sys_prompt},
            {"role": "user", "content": question},
        ],
        "temperature": 0,
    }
    if concise:
        # 踩坑：max_tokens=80 太紧 —— 模型偶尔先「想一段」再回答，正文会被截成空串；
        # 200 足够放下 ≤40 字的正文 + 少量前置思考，输出 token 仍明显低于不约束。
        kwargs["max_tokens"] = 200
    resp = await client.chat.completions.create(**kwargs)
    if resp.model != MODEL:
        raise RuntimeError(f"模型不符：期望 {MODEL}，实际 {resp.model}")
    content = resp.choices[0].message.content or ""
    usage = resp.usage
    in_tok = int(getattr(usage, "prompt_tokens", 0) or 0)
    out_tok = int(getattr(usage, "completion_tokens", 0) or 0)
    tokens = int(getattr(usage, "total_tokens", 0) or (in_tok + out_tok))
    return content, tokens, in_tok, out_tok


# ---------------------------------------------------------------- 鉴权 / 限流
class TokenRequest(BaseModel):
    user: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_.\-]+$",
                      description="用户名（真实系统里应当先验账号密码 / SSO 再发 token）")
    ttl_seconds: int = Field(default=3600, ge=-60, le=86400, description="有效期秒数；负数用于演示过期 token")


class AskRequest(BaseModel):
    question: str = Field(min_length=1, max_length=2000)
    request_id: str | None = Field(default=None, max_length=64, description="幂等键；不传则用 X-Request-ID")
    # ---- 可观测相关参数（都可省略，省略时行为与原版一致）----
    history: list[str] | None = Field(default=None, max_length=40, description="历史轮次（多轮上下文 / 裁剪实验用）")
    trim: bool = Field(default=False, description="消融实验：历史只留最近 2 轮 + 摘要占位（省输入 token）")
    concise: bool = Field(default=False, description="消融实验：输出约束（回答 ≤40 字 + max_tokens=200）")
    no_cache: bool = Field(default=False, description="消融实验：跳过缓存（不读不写），同一问题在各实验臂可比")


class TaskRequest(BaseModel):
    question: str = Field(min_length=1, max_length=2000)
    request_id: str | None = Field(default=None, max_length=64)


def issue_token(settings: Settings, user: str, ttl_seconds: int) -> str:
    now = int(_now())
    return jwt.encode({"sub": user, "iat": now, "exp": now + ttl_seconds}, settings.jwt_secret, algorithm="HS256")


async def get_user(request: Request, authorization: str | None = Header(default=None)) -> str:
    if not authorization or not authorization.lower().startswith("bearer "):
        raise HTTPException(status_code=401, detail="缺少 Bearer token", headers={"WWW-Authenticate": "Bearer"})
    token = authorization.split(" ", 1)[1].strip()
    secret = request.app.state.settings.jwt_secret
    try:
        payload = jwt.decode(token, secret, algorithms=["HS256"])
    except jwt.ExpiredSignatureError:
        raise HTTPException(status_code=401, detail="token 已过期")
    except jwt.InvalidTokenError:
        raise HTTPException(status_code=401, detail="token 无效或签名不匹配")
    user = payload.get("sub")
    if not user:
        raise HTTPException(status_code=401, detail="token 缺少 sub")
    request.state.user = user
    await obs.touch_user(request.app.state.redis, user)
    return user


async def check_rate_limit(request: Request, user: str) -> None:
    """按用户固定窗口计数：INCR 原子计数，首次设置过期。超限 429 + Retry-After。"""
    st = request.app.state
    s: Settings = st.settings
    window_id = int(_now() // s.rate_window)
    key = f"api:rl:{user}:{window_id}"
    n = await st.redis.incr(key)
    if n == 1:
        await st.redis.expire(key, int(s.rate_window) + 1)
    remaining = max(0, s.rate_limit - n)
    request.state.extra_headers = {
        "X-RateLimit-Limit": str(s.rate_limit),
        "X-RateLimit-Remaining": str(remaining),
        "X-RateLimit-Window": f"{s.rate_window:.0f}s",
    }
    if n > s.rate_limit:
        await st.redis.incr("api:stats:rate_limited")
        retry_after = max(1, int(s.rate_window - (_now() % s.rate_window)) + 1)
        request.state.extra_headers["Retry-After"] = str(retry_after)
        raise HTTPException(
            status_code=429,
            detail=f"限流：每 {s.rate_window:.0f} 秒最多 {s.rate_limit} 次，请 {retry_after} 秒后重试",
            headers={"Retry-After": str(retry_after)},
        )


# ---------------------------------------------------------------- 长任务
async def _run_task(app: FastAPI, task_id: str) -> None:
    """worker 实际执行：模拟「规划 → 工具 → 回答」多步 Agent。"""
    st = app.state
    s: Settings = st.settings
    key = f"api:task:{task_id}"
    rec = await st.redis.hgetall(key)
    if not rec:
        return
    question, user = rec.get("question", ""), rec.get("user", "-")
    await st.redis.hset(key, mapping={"status": "running", "started_at": f"{_now():.3f}"})
    # worker 是另一条协程链，trace 上下文要从任务记录里恢复，否则任务 trace 断成孤岛
    tok = obs.start_trace(rec.get("trace_id") or obs.new_trace_id())
    try:
        wait_ms = round(max(0.0, _now() - float(rec.get("enqueued_at", _now()))) * 1000, 1)
        async with obs.Span("task", task_id=task_id, user=user, feature="task", queue_wait_ms=wait_ms) as tsp:
            # 第 1 步：模型规划（受并发上限保护，占 1 次模型调用）
            plan, tokens, in1, out1 = await call_model(app, f"请把这个问题拆成 2 步计划：{question}", user, purpose="task-plan")
            steps = ["plan: " + plan[:60]]
            # 第 2 步：工具（模拟耗时；span 记工具名与返回条数，而不是全文）
            async with obs.Span("tool.list_vulns", tool="list_vulns", tool_rows=5) as toolsp:
                await asyncio.sleep(s.sim_task_step if s.llm_mode == "sim" else 0.05)
                toolsp.attrs["result_tokens"] = 42
            steps.append("tool: list_vulns(高危) → 5 条")
            # 第 3 步：回答（再 1 次模型调用）
            answer, tokens2, in2, out2 = await call_model(app, question, user, purpose="task-answer")
            steps.append("answer: " + answer[:60])
            tsp.attrs["tokens_total"] = tokens + tokens2
        await st.redis.hset(
            key,
            mapping={
                "status": "done",
                "answer": answer,
                "steps": json.dumps(steps, ensure_ascii=False),
                "tokens": str(tokens + tokens2),
                "finished_at": f"{_now():.3f}",
                "trace": (await st.redis.hget(key, "trace") or "") + f"task={task_id} nodes=plan,tool,answer",
            },
        )
    finally:
        obs.end_trace(tok)
    await st.redis.expire(key, s.task_ttl)
    await st.redis.incr("api:stats:task_done")
    await obs.record_task(st.redis, "done")


async def _worker(app: FastAPI, wid: int) -> None:
    st = app.state
    while True:
        task_id = await st.queue.get()
        try:
            await _run_task(app, task_id)
        except asyncio.CancelledError:
            raise
        except Exception as e:  # 单任务失败不能拖垮 worker
            await st.redis.hset(
                f"api:task:{task_id}",
                mapping={"status": "failed", "error": str(e)[:200], "finished_at": f"{_now():.3f}"},
            )
            await st.redis.incr("api:stats:errors")
            await obs.record_task(st.redis, "failed")
        finally:
            st.queue.task_done()


# ---------------------------------------------------------------- 应用工厂
def create_app(settings: Settings | None = None) -> FastAPI:
    s = settings or Settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.settings = s
        app.state.redis = await make_redis()
        app.state.queue = asyncio.Queue(maxsize=s.queue_max)
        app.state.model_sem = asyncio.Semaphore(s.model_concurrency) if s.model_concurrency > 0 else asyncio.Semaphore(10_000)
        app.state.inflight = 0
        app.state.peak = 0
        app.state.workers = [asyncio.create_task(_worker(app, i)) for i in range(s.workers)]
        try:
            yield
        finally:
            for w in app.state.workers:
                w.cancel()
            await asyncio.gather(*app.state.workers, return_exceptions=True)
            await app.state.redis.aclose()

    app = FastAPI(title="CMDCReport Agent API（工程化版）", version="1.0.0", lifespan=lifespan)

    @app.middleware("http")
    async def request_id_middleware(request: Request, call_next):
        rid = request.headers.get("X-Request-ID") or uuid.uuid4().hex[:12]
        request.state.request_id = rid
        request.state.extra_headers = {}
        path = request.url.path
        route = obs.normalize_route(path) if hasattr(obs, "normalize_route") else path
        traced = obs.enabled() and not obs.is_skipped_path(path)
        t0 = time.perf_counter()
        sp = None
        tok = None
        if traced:
            tok = obs.start_trace(obs.new_trace_id())
            sp = obs.Span("http.request", route=route, method=request.method)
            request.state.trace_id = sp.trace_id
            await sp.__aenter__()
        try:
            resp = await call_next(request)
        except Exception:
            if traced and sp is not None:
                dur = (time.perf_counter() - t0) * 1000
                await sp.__aexit__(*sys.exc_info())
                obs.end_trace(tok)
                await obs.record_http(app.state.redis, route=route, status=500, ms=dur,
                                      trace_id=sp.trace_id, user=getattr(request.state, "user", None))
            raise
        resp.headers["X-Request-ID"] = rid
        resp.headers["X-Process-Time-Ms"] = f"{(time.perf_counter() - t0) * 1000:.1f}"
        if traced and sp is not None:
            dur = (time.perf_counter() - t0) * 1000
            resp.headers["X-Trace-ID"] = sp.trace_id
            sp.attrs["status"] = resp.status_code
            await sp.__aexit__(None, None, None)
            obs.end_trace(tok)
            await obs.record_http(app.state.redis, route=route, status=resp.status_code, ms=dur,
                                  trace_id=sp.trace_id, user=getattr(request.state, "user", None))
        for k, v in getattr(request.state, "extra_headers", {}).items():
            if k != "Retry-After" or resp.status_code == 429:
                resp.headers[k] = v
        return resp

    @app.get("/health")
    async def health():
        st = app.state
        return {
            "status": "ok",
            "model": MODEL,
            "llm_mode": s.llm_mode,
            "redis": redis_backend(),
            "queue_size": st.queue.qsize(),
            "queue_max": s.queue_max,
            "workers": s.workers,
        }

    @app.post("/v1/auth/token")
    async def auth_token(req: TokenRequest):
        token = issue_token(s, req.user, req.ttl_seconds)
        return {"token": token, "token_type": "bearer", "user": req.user, "expires_in": req.ttl_seconds}

    @app.get("/v1/stats")
    async def stats():
        st = app.state
        out: dict[str, Any] = {}
        for k in STAT_KEYS:
            v = await st.redis.get(f"api:stats:{k}")
            out[k] = int(v) if v is not None else 0
        out["queue_size"] = st.queue.qsize()
        return out

    @app.get("/v1/cache/ttl")
    async def cache_ttl(question: str, user: str = Depends(get_user)):
        """自检接口：看某个问题的缓存键与剩余 TTL（按当前用户算作用域）。"""
        scope = f"user:{user}" if _is_personal(question) else "public"
        key = f"api:cache:{scope}:{MODEL}:{_qhash(question)}"
        return {"key": key, "scope": scope, "ttl": await app.state.redis.ttl(key)}

    @app.post("/v1/ask")
    async def ask(req: AskRequest, request: Request, user: str = Depends(get_user)):
        st = app.state
        t0 = time.perf_counter()
        await st.redis.incr("api:stats:requests")
        await check_rate_limit(request, user)
        rid = req.request_id or request.state.request_id
        idem_key = f"api:idem:{user}:{rid}"

        # 1) 幂等：同一个 (user, request_id) 只执行一次
        claimed = await st.redis.set(idem_key, json.dumps({"status": "pending"}), nx=True, ex=s.idem_ttl)
        if not claimed:
            for _ in range(20):  # 正在处理中 → 等最多 2 秒
                raw = await st.redis.get(idem_key)
                rec = json.loads(raw) if raw else {"status": "pending"}
                if rec.get("status") == "done":
                    await st.redis.incr("api:stats:idem_replays")
                    body = dict(rec["response"])
                    body["replayed"] = True
                    body["request_id"] = rid
                    return JSONResponse(body)
                await asyncio.sleep(0.1)
            raise HTTPException(status_code=409, detail="同一 request_id 正在处理中，请稍后重试")

        # 2) 规则短路（降本 ③）：命中 FAQ 直接回模板 —— 0 token、0 模型调用，连缓存都不查
        faq = _faq_answer(req.question)
        if faq:
            await obs.record_shortcircuit(st.redis)
            body = {
                "answer": faq,
                "source": "shortcircuit",
                "cache_hit": False,
                "cache_scope": "rule",
                "tokens": 0,
                "in_tokens": 0,
                "out_tokens": 0,
                "model": MODEL,
                "user": user,
                "request_id": rid,
                "replayed": False,
                "trace_id": getattr(request.state, "trace_id", None),
                "ms": round((time.perf_counter() - t0) * 1000, 1),
            }
            await st.redis.set(idem_key, json.dumps({"status": "done", "response": body}, ensure_ascii=False), ex=s.idem_ttl)
            return JSONResponse(body)

        # 3) 缓存：公共题共享缓存；个人题按 user 隔离（防串数据）
        personal = _is_personal(req.question)
        scope = f"user:{user}" if personal else "public"
        cache_key = f"api:cache:{scope}:{MODEL}:{_qhash(req.question)}"
        use_cache = not req.no_cache
        cached = await st.redis.get(cache_key) if use_cache else None
        if cached:
            await st.redis.incr("api:stats:cache_hits")
            await obs.record_cache(st.redis, True)
            body = {
                "answer": cached,
                "source": "cache",
                "cache_hit": True,
                "cache_scope": scope,
                "tokens": 0,
                "in_tokens": 0,
                "out_tokens": 0,
                "model": MODEL,
                "user": user,
                "request_id": rid,
                "replayed": False,
                "trace_id": getattr(request.state, "trace_id", None),
                "ms": round((time.perf_counter() - t0) * 1000, 1),
            }
        else:
            if use_cache:
                await st.redis.incr("api:stats:cache_misses")
                await obs.record_cache(st.redis, False)
            # 消融实验入口：history/trim 控制多轮上下文是否裁剪；concise 控制输出长度
            prompt = _build_prompt(req.question, req.history, req.trim)
            try:
                answer, tokens, in_tok, out_tok = await call_model(
                    app, prompt, user, purpose="ask", concise=req.concise
                )
            except Exception as e:
                await st.redis.incr("api:stats:errors")
                await st.redis.delete(idem_key)
                raise HTTPException(status_code=502, detail=f"模型调用失败：{str(e)[:120]}")
            if use_cache:
                await st.redis.set(cache_key, answer, ex=s.cache_ttl)
            body = {
                "answer": answer,
                "source": "model",
                "cache_hit": False,
                "cache_scope": scope if use_cache else "off",
                "tokens": tokens,
                "in_tokens": in_tok,
                "out_tokens": out_tok,
                "model": MODEL,
                "user": user,
                "request_id": rid,
                "replayed": False,
                "trace_id": getattr(request.state, "trace_id", None),
                "ms": round((time.perf_counter() - t0) * 1000, 1),
            }
        await st.redis.set(idem_key, json.dumps({"status": "done", "response": body}, ensure_ascii=False), ex=s.idem_ttl)
        return JSONResponse(body)

    @app.post("/v1/tasks", status_code=202)
    async def submit_task(req: TaskRequest, request: Request, user: str = Depends(get_user)):
        st = app.state
        await st.redis.incr("api:stats:requests")
        await check_rate_limit(request, user)
        rid = req.request_id or request.state.request_id
        idem_key = f"api:idem:{user}:{rid}"

        # 幂等：重复提交返回同一个 task_id（不会重复建任务）
        existing = await st.redis.get(idem_key)
        if existing:
            rec = json.loads(existing)
            await st.redis.incr("api:stats:idem_replays")
            task_id = rec["task_id"]
            cur = await st.redis.hgetall(f"api:task:{task_id}")
            return JSONResponse(
                {"task_id": task_id, "status": cur.get("status", "queued"), "replayed": True, "request_id": rid},
                status_code=202,
            )

        task_id = "t-" + uuid.uuid4().hex[:10]
        tid = getattr(request.state, "trace_id", None) or obs.current_trace() or ""
        # 先写任务记录再入队：反过来的话 worker 可能先 pop 到 task_id 但读不到 hash（此前的竞态，已修复）
        await st.redis.hset(
            f"api:task:{task_id}",
            mapping={
                "task_id": task_id,
                "status": "queued",
                "question": req.question,
                "user": user,
                "enqueued_at": f"{_now():.3f}",
                "tokens": "0",
                "trace_id": tid,
            },
        )
        await st.redis.expire(f"api:task:{task_id}", s.task_ttl)
        try:
            st.queue.put_nowait(task_id)
        except asyncio.QueueFull:
            await st.redis.delete(f"api:task:{task_id}")
            await st.redis.incr("api:stats:task_rejected_queue_full")
            request.state.extra_headers["Retry-After"] = "2"
            raise HTTPException(status_code=503, detail="任务队列已满，请稍后重试", headers={"Retry-After": "2"})

        await st.redis.set(idem_key, json.dumps({"task_id": task_id}, ensure_ascii=False), ex=s.idem_ttl)
        await st.redis.incr("api:stats:task_submitted")
        await obs.record_task(st.redis, "submitted")
        return JSONResponse(
            {
                "task_id": task_id,
                "status": "queued",
                "replayed": False,
                "request_id": rid,
                "trace_id": tid or None,
                "queue_size": st.queue.qsize(),
                "poll": f"/v1/tasks/{task_id}",
            },
            status_code=202,
        )

    @app.get("/v1/tasks/{task_id}")
    async def get_task(task_id: str, user: str = Depends(get_user)):
        rec = await app.state.redis.hgetall(f"api:task:{task_id}")
        if not rec:
            raise HTTPException(status_code=404, detail="任务不存在或已过期")
        if rec.get("user") != user:  # 越权检查：别人的任务看不到
            raise HTTPException(status_code=404, detail="任务不存在或已过期")
        out = dict(rec)
        if "steps" in out:
            try:
                out["steps"] = json.loads(out["steps"])
            except Exception:
                pass
        return out

    # ------------------------------------------------------------ 可观测接口
    ui_dir = Path(os.getenv("OBS_UI_DIR") or (Path(__file__).resolve().parent / "ui"))

    @app.get("/v1/metrics")
    async def metrics():
        """Prometheus 文本格式指标（自建三支柱之一：可被 Grafana / 抓取器直接抓）。"""
        if not hasattr(obs, "render_prometheus"):
            return PlainTextResponse("# obs module not loaded\n", media_type="text/plain; charset=utf-8")
        text = await obs.render_prometheus(app.state.redis, app.state)
        return PlainTextResponse(text, media_type="text/plain; version=0.0.4; charset=utf-8")

    @app.get("/v1/cost")
    async def cost():
        """看板 JSON 快照：总量 / 四维成本 / 24h 曲线 / 延迟分位 / Top 请求 / 告警。"""
        if not hasattr(obs, "build_cost_snapshot"):
            return {"obs_enabled": False, "error": "obs 模块未加载"}
        return await obs.build_cost_snapshot(app.state.redis, app.state)

    @app.get("/v1/traces/{trace_id}")
    async def trace_detail(trace_id: str):
        """按 trace_id 取一条链路：JSONL 明细 + Redis 摘要（成本 / 状态）。"""
        if not hasattr(obs, "read_trace"):
            raise HTTPException(status_code=503, detail="obs 模块未加载")
        d = obs.read_trace(trace_id)
        try:
            summ = await app.state.redis.hgetall(f"obs:trace:{trace_id}")
        except Exception:
            summ = {}
        if summ:
            d["summary"] = summ
        return d

    @app.get("/ui")
    async def ui_index():
        f = ui_dir / "dashboard.html"
        if not f.exists():
            raise HTTPException(status_code=404, detail=f"看板文件不存在：{f}（设置 OBS_UI_DIR 指向 ui 目录）")
        return FileResponse(f, media_type="text/html; charset=utf-8")

    @app.get("/ui/{fname}")
    async def ui_asset(fname: str):
        if "/" in fname or "\\" in fname or ".." in fname:
            raise HTTPException(status_code=400, detail="非法文件名")
        f = ui_dir / fname
        if not f.is_file():
            raise HTTPException(status_code=404, detail="静态文件不存在")
        if fname.endswith(".js"):
            media = "application/javascript; charset=utf-8"
        elif fname.endswith(".css"):
            media = "text/css; charset=utf-8"
        elif fname.endswith(".html"):
            media = "text/html; charset=utf-8"
        else:
            media = "application/octet-stream"
        return FileResponse(f, media_type=media)

    return app


app = create_app()
