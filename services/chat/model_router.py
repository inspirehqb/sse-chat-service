"""多模型路由与降级（sse-chat-service）。

链路：primary(deepseek-flash) → backup(备用模型，没配置就跳过) → ollama(本地) → 友好报错

设计要点：
1. 重试只在「还没向客户端吐出第一个 token」之前做。已经吐字再重试 = 用户看到重复输出。
   所以流式降级的前提是「零字节已输出」，吐过字之后上游断流只能发 error 事件。
2. 每个通道独立 timeout / max_attempts；熔断连续失败 N 次后短时间直接跳过（不再等超时）。
3. 每次请求先发一条 meta 事件：provider / model / degraded / ttft_ms / prompt 版本 / tried 链路。
4. openai SDK 必须 max_retries=0，否则 SDK 重试 2 次 × 外层重试 = 调用次数被放大。
"""

from __future__ import annotations

import asyncio
import os
import time
from dataclasses import dataclass
from typing import Any, AsyncIterator

from openai import AsyncOpenAI
from tenacity import (
    AsyncRetrying,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential_jitter,
)

FRIENDLY_MESSAGE = "AI 助手暂时不可用，请稍后重试；你的问题已记录，不会丢失。"


class RetryableError(Exception):
    """瞬时错误：429 / 5xx / 超时 / 连接失败。"""


class FatalError(Exception):
    """不可重试：400 / 401 / 403 / 内容违规。"""


class EmptyContentError(FatalError):
    """上游正常结束但没有任何正文（多为 max_tokens 太小被思考过程吃掉）→ 换通道也没用。"""


def is_transient(exc: BaseException) -> bool:
    return isinstance(exc, (RetryableError, TimeoutError, asyncio.TimeoutError, ConnectionError))


def _normalize(exc: BaseException) -> BaseException:
    """把 SDK 的异常翻译成 Retryable / Fatal。

    注意：openai SDK 抛的是 APIConnectionError / APITimeoutError，
    不是内置 ConnectionError / TimeoutError，所以按类名兜一层。
    """
    if isinstance(exc, (RetryableError, FatalError)):
        return exc
    status = getattr(exc, "status_code", None)
    cls = type(exc).__name__
    transport = (
        ("Connection" in cls)
        or ("Timeout" in cls)
        or isinstance(exc, (TimeoutError, asyncio.TimeoutError, ConnectionError))
    )
    if status in (429, 500, 502, 503, 504) or transport:
        return RetryableError(f"HTTP {status or 'timeout/conn'}: {str(exc)[:120]}")
    return FatalError(str(exc)[:200])


# ---------------------------------------------------------------------------
# 熔断器：连续失败 fail_threshold 次 → open；reset_after 秒后放行一次（半开）
# ---------------------------------------------------------------------------
class CircuitBreaker:
    def __init__(self, fail_threshold: int = 3, reset_after: float = 30.0) -> None:
        self.fail_threshold = fail_threshold
        self.reset_after = reset_after
        self.fails: dict[str, int] = {}
        self.opened_at: dict[str, float] = {}

    def allow(self, name: str) -> bool:
        opened = self.opened_at.get(name)
        if opened is None:
            return True
        if time.time() - opened >= self.reset_after:
            # 半开：放这一条过去试探，成功 on_success 会清状态，失败会重新打开
            self.opened_at.pop(name, None)
            self.fails[name] = 0
            return True
        return False

    def on_success(self, name: str) -> None:
        self.fails[name] = 0
        self.opened_at.pop(name, None)

    def on_failure(self, name: str) -> None:
        self.fails[name] = self.fails.get(name, 0) + 1
        if self.fails[name] >= self.fail_threshold:
            self.opened_at[name] = time.time()

    def state(self) -> dict[str, Any]:
        return {
            "fails": dict(self.fails),
            "open": sorted(self.opened_at.keys()),
        }


@dataclass
class Provider:
    name: str
    model: str
    client: AsyncOpenAI
    timeout: float = 20.0
    max_attempts: int = 2
    broke: bool = False       # 故障注入开关（演示降级用）


def _delta(chunk: Any) -> str:
    if not chunk or not chunk.choices:
        return ""
    d = chunk.choices[0].delta
    return (d.content or "") if d is not None else ""


class ModelRouter:
    def __init__(self, providers: list[Provider], breaker: CircuitBreaker | None = None) -> None:
        self.providers = providers
        self.breaker = breaker or CircuitBreaker()

    # ---------------- 打开流并等到第一个 token ----------------
    async def _open(self, p: Provider, messages: list[dict], max_tokens: int | None):
        """返回 (stream_iterator, first_text)。失败抛异常时尚未向客户端输出任何内容。"""
        if p.broke:
            await asyncio.sleep(0.05)
            raise RetryableError("故障注入：该通道不可用（503）")
        kwargs: dict[str, Any] = dict(model=p.model, messages=messages, stream=True, temperature=0)
        if max_tokens:
            kwargs["max_tokens"] = max_tokens
        stream = await asyncio.wait_for(p.client.chat.completions.create(**kwargs), timeout=p.timeout)
        it = stream.__aiter__()
        while True:
            try:
                chunk = await asyncio.wait_for(it.__anext__(), timeout=p.timeout)
            except StopAsyncIteration:
                # 流正常结束却一个正文 token 都没有：常见于 max_tokens 太小，被思考过程吃掉，
                # 或内容被安全过滤。属于请求级问题而不是通道故障 → 不重试、不计入熔断、不降级。
                raise EmptyContentError("上游未产出正文（0 token）：可能是 max_tokens 太小或内容被过滤")
            text = _delta(chunk)
            if text:
                return it, text

    async def _with_retry(self, p: Provider, messages: list[dict], max_tokens: int | None):
        async def once():
            try:
                return await self._open(p, messages, max_tokens)
            except Exception as exc:  # noqa: BLE001
                raise _normalize(exc)

        async for attempt in AsyncRetrying(
            stop=stop_after_attempt(p.max_attempts),
            wait=wait_exponential_jitter(multiplier=0.3, max=2.0, exp_base=2, jitter=0.1),
            retry=retry_if_exception(is_transient),
            reraise=True,
        ):
            with attempt:
                return await once()
        raise RetryableError("不可达")  # 让类型检查闭嘴

    # ---------------- 流式对话（带降级） ----------------
    async def stream_chat(
        self,
        messages: list[dict],
        *,
        request_id: str,
        prompt_meta: dict | None = None,
        max_tokens: int | None = None,
    ) -> AsyncIterator[dict]:
        t_all = time.perf_counter()
        tried: list[dict] = []

        for idx, p in enumerate(self.providers):
            if not self.breaker.allow(p.name):
                tried.append({"provider": p.name, "skipped": "circuit_open"})
                continue
            t0 = time.perf_counter()
            try:
                it, first = await self._with_retry(p, messages, max_tokens)
            except Exception as exc:  # noqa: BLE001
                exc = _normalize(exc)
                tried.append({
                    "provider": p.name,
                    "error": f"{type(exc).__name__}: {exc}"[:160],
                    "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
                })
                if isinstance(exc, EmptyContentError):
                    yield {
                        "type": "error",
                        "request_id": request_id,
                        "provider": p.name,
                        "error_code": "EMPTY_CONTENT",
                        "message": "模型没有产出正文，请把 max_tokens 调大一些（本模型思考过程也占 token）后重试。",
                        "degraded": False,
                        "tried": tried,
                    }
                    return
                if not isinstance(exc, FatalError):
                    self.breaker.on_failure(p.name)
                continue

            # 拿到首 token：确定走这条通道，发 meta
            self.breaker.on_success(p.name)
            ttft_ms = round((time.perf_counter() - t0) * 1000, 1)
            degraded = idx > 0
            yield {
                "type": "meta",
                "request_id": request_id,
                "provider": p.name,
                "model": p.model,
                "degraded": degraded,
                "ttft_ms": ttft_ms,
                "prompt": prompt_meta or {},
                "tried": tried,
            }

            n = 0
            try:
                yield {"type": "token", "text": first}
                n += 1
                while True:
                    try:
                        chunk = await asyncio.wait_for(it.__anext__(), timeout=p.timeout)
                    except StopAsyncIteration:
                        break
                    text = _delta(chunk)
                    if text:
                        yield {"type": "token", "text": text}
                        n += 1
                yield {
                    "type": "done",
                    "request_id": request_id,
                    "provider": p.name,
                    "model": p.model,
                    "degraded": degraded,
                    "tokens": n,
                    "ttft_ms": ttft_ms,
                    "elapsed_ms": round((time.perf_counter() - t_all) * 1000, 1),
                }
            except Exception as exc:  # noqa: BLE001  已经开始输出，不能切换通道
                exc = _normalize(exc)
                yield {
                    "type": "error",
                    "request_id": request_id,
                    "provider": p.name,
                    "emitted_tokens": n,
                    "degraded": degraded,
                    "error_code": "STREAM_INTERRUPTED",
                    "message": "生成中断，已输出的内容可继续使用；可用同一 request_id 重试。",
                    "detail": f"{type(exc).__name__}: {exc}"[:160],
                }
            return

        # 所有通道都失败 → 结构化友好报错
        yield {
            "type": "error",
            "request_id": request_id,
            "error_code": "AI_SERVICE_UNAVAILABLE",
            "message": FRIENDLY_MESSAGE,
            "degraded": False,
            "tried": tried,
        }

    # ---------------- 非流式对话（带降级） ----------------
    async def chat(
        self,
        messages: list[dict],
        *,
        request_id: str,
        prompt_meta: dict | None = None,
        max_tokens: int | None = None,
    ) -> dict:
        tried: list[dict] = []
        for idx, p in enumerate(self.providers):
            if not self.breaker.allow(p.name):
                tried.append({"provider": p.name, "skipped": "circuit_open"})
                continue
            t0 = time.perf_counter()
            try:
                kwargs: dict[str, Any] = dict(model=p.model, messages=messages, temperature=0)
                if max_tokens:
                    kwargs["max_tokens"] = max_tokens

                async def once():
                    if p.broke:
                        await asyncio.sleep(0.05)
                        raise RetryableError("故障注入：该通道不可用（503）")
                    try:
                        return await asyncio.wait_for(
                            p.client.chat.completions.create(**kwargs), timeout=p.timeout
                        )
                    except Exception as exc:  # noqa: BLE001
                        raise _normalize(exc)

                resp = None
                async for attempt in AsyncRetrying(
                    stop=stop_after_attempt(p.max_attempts),
                    wait=wait_exponential_jitter(multiplier=0.3, max=2.0, exp_base=2, jitter=0.1),
                    retry=retry_if_exception(is_transient),
                    reraise=True,
                ):
                    with attempt:
                        resp = await once()
            except Exception as exc:  # noqa: BLE001
                exc = _normalize(exc)
                tried.append({
                    "provider": p.name,
                    "error": f"{type(exc).__name__}: {exc}"[:160],
                    "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
                })
                if not isinstance(exc, FatalError):
                    self.breaker.on_failure(p.name)
                continue

            self.breaker.on_success(p.name)
            answer = (resp.choices[0].message.content or "").strip()
            if not answer:
                return {
                    "ok": False,
                    "request_id": request_id,
                    "provider": p.name,
                    "degraded": idx > 0,
                    "error": {
                        "error_code": "EMPTY_CONTENT",
                        "message": "模型没有产出正文，请把 max_tokens 调大一些（本模型思考过程也占 token）后重试。",
                        "tried": tried,
                    },
                }
            return {
                "ok": True,
                "request_id": request_id,
                "provider": p.name,
                "model": resp.model,
                "degraded": idx > 0,
                "answer": answer,
                "prompt_tokens": getattr(resp.usage, "prompt_tokens", 0),
                "completion_tokens": getattr(resp.usage, "completion_tokens", 0),
                "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
                "prompt": prompt_meta or {},
                "tried": tried,
            }

        return {
            "ok": False,
            "request_id": request_id,
            "degraded": False,
            "error": {
                "error_code": "AI_SERVICE_UNAVAILABLE",
                "message": FRIENDLY_MESSAGE,
                "tried": tried,
            },
        }


# ---------------------------------------------------------------------------
# 按环境变量装配默认路由器
# ---------------------------------------------------------------------------
def build_default_router() -> ModelRouter:
    primary = Provider(
        name="primary",
        model=os.getenv("PRIMARY_MODEL", "deepseek-flash"),
        client=AsyncOpenAI(
            api_key=os.getenv("LLM_API_KEY") or "not-set",
            base_url=os.getenv("LLM_BASE_URL", "https://api.deepseek.com"),
            timeout=30.0,
            max_retries=0,
        ),
        timeout=20.0,
        max_attempts=2,
        broke=os.getenv("FORCE_PRIMARY_BROKEN", "") == "1",
    )
    providers: list[Provider] = [primary]

    # 便宜模型通道：配了 LLM_BACKUP_BASE_URL + LLM_BACKUP_MODEL 才启用
    if os.getenv("LLM_BACKUP_BASE_URL") and os.getenv("LLM_BACKUP_MODEL"):
        providers.append(
            Provider(
                name="backup",
                model=os.environ["LLM_BACKUP_MODEL"],
                client=AsyncOpenAI(
                    api_key=os.getenv("LLM_BACKUP_API_KEY") or os.getenv("LLM_API_KEY") or "not-set",
                    base_url=os.environ["LLM_BACKUP_BASE_URL"],
                    timeout=30.0,
                    max_retries=0,
                ),
                timeout=20.0,
                max_attempts=1,
                broke=os.getenv("FORCE_BACKUP_BROKEN", "") == "1",
            )
        )

    providers.append(
        Provider(
            name="ollama",
            model=os.getenv("OLLAMA_MODEL", "qwen2.5:0.5b"),
            client=AsyncOpenAI(
                api_key="ollama",
                base_url=os.getenv("OLLAMA_BASE_URL", "http://127.0.0.1:11434/v1"),
                timeout=60.0,
                max_retries=0,
            ),
            timeout=60.0,
            max_attempts=1,
            broke=os.getenv("FORCE_OLLAMA_BROKEN", "") == "1",
        )
    )
    return ModelRouter(providers, CircuitBreaker(fail_threshold=int(os.getenv("BREAKER_FAILS", "3")), reset_after=float(os.getenv("BREAKER_RESET", "30"))))


if __name__ == "__main__":
    r = build_default_router()
    for p in r.providers:
        print(f"{p.name:8s} model={p.model:20s} timeout={p.timeout} attempts={p.max_attempts} broke={p.broke}")
