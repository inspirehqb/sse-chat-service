# -*- coding: utf-8 -*-
"""门禁第 1 层（续）：流式对话服务的零 Token 断言集。

被测对象：services/chat（server.py 的 4 个路由 + model_router.py 的降级/兜底逻辑）。
「模型」全部换成假客户端（不联网、不产生 Token 费用；openai 的 AsyncOpenAI 只在 server 导入时被
build_default_router 构造，不打网络，测试里再把 server.router 换成假路由器）。

覆盖：
  1) SSE 帧序列：meta → token* → done，空 delta 被过滤、token 序号 i 连续、done.tokens 对得上
  2) 首 token 之前可降级：primary 不可用 → 换下一档，meta.degraded=true、tried 里有原因
  3) 上游 0 正文 → 只发一条 error（error_code=EMPTY_CONTENT），不发 meta/done、**不换通道**（降级也没用）
  4) 已吐字后断流 → STREAM_INTERRUPTED，emitted_tokens 正确、**不能换通道**（不能让用户看到重复输出）
  5) 全通道不可用 → AI_SERVICE_UNAVAILABLE + 友好文案 + tried 里每条通道的失败原因
  6) 非流式 /chat：ok=True 与 EMPTY_CONTENT 两个分支
  7) /health 暴露 providers + breaker；/ 返回前端页面；入参校验 422；prompt 版本钉版进 meta
"""
from __future__ import annotations

import asyncio
import json
import types
from contextlib import asynccontextmanager

import httpx
import pytest

import model_router as mr
import server as chat

# ------------------------------------------------------------------ 假模型脚手架
EMPTY_CHUNK = types.SimpleNamespace(choices=[])                       # 没有 choices 的 chunk → _delta 返回 ""


def chunk(text: str | None) -> types.SimpleNamespace:
    """模拟一个 chat.completion.chunk；text=None 表示该帧 delta.content 为空（思考段/角色帧）。"""
    return types.SimpleNamespace(choices=[types.SimpleNamespace(delta=types.SimpleNamespace(content=text))])


class FakeStream:
    """可异步迭代的假流；元素是异常对象时在对应位置抛出（模拟中途断流）。"""

    def __init__(self, items: list) -> None:
        self._items = list(items)

    def __aiter__(self):
        return self

    async def __anext__(self):
        if not self._items:
            raise StopAsyncIteration
        item = self._items.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item


class FakeCompletions:
    """替掉 AsyncOpenAI().chat.completions：create(stream=True) 返回假流，否则返回假整包。"""

    def __init__(self, stream_items: list | None = None, reply: str = "这是假模型的回答。") -> None:
        self._stream_items = list(stream_items or [])
        self._reply = reply
        self.calls: list[dict] = []

    async def create(self, **kwargs):
        self.calls.append(kwargs)
        if kwargs.get("stream"):
            return FakeStream(self._stream_items)
        return types.SimpleNamespace(
            choices=[types.SimpleNamespace(message=types.SimpleNamespace(content=self._reply))],
            model=kwargs.get("model"),
            usage=types.SimpleNamespace(prompt_tokens=11, completion_tokens=7),
        )


def provider(name: str, completions: FakeCompletions, *, model: str = "deepseek-flash", broke: bool = False) -> mr.Provider:
    client = types.SimpleNamespace(chat=types.SimpleNamespace(completions=completions))
    return mr.Provider(name=name, model=model, client=client, timeout=5.0, max_attempts=1, broke=broke)


@asynccontextmanager
async def chat_client(router: mr.ModelRouter):
    """进程内起对话服务 的 app（不起端口），并把全局 router 换成假路由器，退出时还原。"""
    old = chat.router
    chat.router = router
    try:
        transport = httpx.ASGITransport(app=chat.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
            yield c
    finally:
        chat.router = old


def parse_sse(text: str) -> list[dict]:
    """把 SSE（Server-Sent Events，服务器推送事件流） 原文解析成 [{event, id, data}]。"""
    frames: list[dict] = []
    for block in text.replace("\r\n", "\n").strip().split("\n\n"):
        ev, eid, data = None, None, []
        for line in block.split("\n"):
            if line.startswith("event:"):
                ev = line[len("event:"):].strip()
            elif line.startswith("id:"):
                eid = line[len("id:"):].strip()
            elif line.startswith("data:"):
                data.append(line[len("data:"):].strip())
        if ev is None and not data:
            continue
        frames.append({"event": ev, "id": eid, "data": json.loads("\n".join(data)) if data else None})
    return frames


def make_router(*providers: mr.Provider) -> mr.ModelRouter:
    return mr.ModelRouter(list(providers), mr.CircuitBreaker(fail_threshold=3, reset_after=30.0))


# ------------------------------------------------------------------ 1. 正常流：meta → token* → done
def test_stream_frames_meta_token_done():
    async def go():
        comp = FakeCompletions(stream_items=[chunk("你"), EMPTY_CHUNK, chunk(None), chunk("好"), chunk("！")])
        router = make_router(provider("primary", comp))
        async with chat_client(router) as c:
            r = await c.post(
                "/chat/stream",
                json={"question": "你好", "request_id": "req-test-1", "max_tokens": 128},
            )
            assert r.status_code == 200
            assert r.headers["content-type"].startswith("text/event-stream"), r.headers["content-type"]
            frames = parse_sse(r.text)

        kinds = [f["event"] for f in frames]
        assert kinds[0] == "meta" and kinds[-1] == "done" and "error" not in kinds
        # meta：谁答的、有没有降级、首字延迟、prompt 版本、回显 request_id
        meta = frames[0]["data"]
        assert meta["provider"] == "primary" and meta["model"] == "deepseek-flash"
        assert meta["degraded"] is False and meta["request_id"] == "req-test-1"
        assert meta["ttft_ms"] >= 0.0
        assert meta["prompt"]["prompt_id"] == "system_assistant" and meta["prompt"]["version"]
        # token：空 delta / None 都被过滤掉，序号 i 连续，文本拼起来就是答案
        toks = [f for f in frames if f["event"] == "token"]
        assert [t["data"]["i"] for t in toks] == [1, 2, 3]
        assert [t["id"] for t in toks] == ["1", "2", "3"]
        assert "".join(t["data"]["text"] for t in toks) == "你好！"
        # done：tokens 与 token 帧数一致，带 ttft_ms / elapsed_ms
        done = frames[-1]["data"]
        assert done["tokens"] == 3 and done["provider"] == "primary" and done["degraded"] is False
        assert done["ttft_ms"] >= 0.0 and done["elapsed_ms"] >= done["ttft_ms"] * 0
        # 传给上游的参数：stream=True、温度 0、max_tokens 透传
        call = comp.calls[0]
        assert call["stream"] is True and call["temperature"] == 0 and call["max_tokens"] == 128
        assert call["model"] == "deepseek-flash"

    asyncio.run(go())


# ------------------------------------------------------------------ 2. 首 token 之前可以降级
def test_stream_degrades_before_first_token():
    async def go():
        primary = provider("primary", FakeCompletions(), broke=True)          # 故障注入：503
        backup = provider("backup", FakeCompletions(stream_items=[chunk("兜"), chunk("底")]), model="backup-model")
        router = make_router(primary, backup)
        async with chat_client(router) as c:
            r = await c.post("/chat/stream", json={"question": "降级测试", "request_id": "req-deg-1"})
            frames = parse_sse(r.text)

        meta = next(f for f in frames if f["event"] == "meta")["data"]
        assert meta["provider"] == "backup" and meta["degraded"] is True
        assert meta["tried"] and meta["tried"][0]["provider"] == "primary" and "503" in meta["tried"][0]["error"]
        done = frames[-1]["data"]
        assert done["provider"] == "backup" and done["degraded"] is True and done["tokens"] == 2

    asyncio.run(go())


# ------------------------------------------------------------------ 3. 上游 0 正文：报 EMPTY_CONTENT，不降级
def test_stream_empty_content_reports_error_and_never_falls_back():
    async def go():
        # 流正常结束但一个正文 token 都没有（max_tokens 太小被思考段吃掉 / 内容被过滤）
        primary_comp = FakeCompletions(stream_items=[EMPTY_CHUNK, chunk(None)])
        backup_comp = FakeCompletions(stream_items=[chunk("不该走到这里")])
        router = make_router(provider("primary", primary_comp), provider("backup", backup_comp))
        async with chat_client(router) as c:
            r = await c.post("/chat/stream", json={"question": "空正文测试", "request_id": "req-empty-1"})
            frames = parse_sse(r.text)

        assert [f["event"] for f in frames] == ["error"]          # 没有 meta、没有 done、没有 token
        err = frames[0]["data"]
        assert err["error_code"] == "EMPTY_CONTENT"
        assert err["provider"] == "primary" and err["degraded"] is False
        assert err["request_id"] == "req-empty-1"
        assert "max_tokens" in err["message"]                     # 错误文案要直接告诉用户怎么改
        assert backup_comp.calls == []                            # 换通道也没用 → 不走降级

    asyncio.run(go())


# ------------------------------------------------------------------ 4. 吐字之后断流：报 STREAM_INTERRUPTED，不换通道
def test_stream_interrupted_after_first_token_does_not_switch_provider():
    async def go():
        primary_comp = FakeCompletions(stream_items=[chunk("前半"), RuntimeError("connection reset by peer")])
        backup_comp = FakeCompletions(stream_items=[chunk("后半（不应出现）")])
        router = make_router(provider("primary", primary_comp), provider("backup", backup_comp))
        async with chat_client(router) as c:
            r = await c.post("/chat/stream", json={"question": "中断测试", "request_id": "req-cut-1"})
            frames = parse_sse(r.text)

        kinds = [f["event"] for f in frames]
        assert kinds == ["meta", "token", "error"]                # 不能再出现第二个 token / done
        assert frames[1]["data"]["text"] == "前半"
        err = frames[2]["data"]
        assert err["error_code"] == "STREAM_INTERRUPTED"
        assert err["emitted_tokens"] == 1 and err["degraded"] is False
        assert backup_comp.calls == []                            # 已经吐字，不能切换通道（否则用户看到重复）

    asyncio.run(go())


# ------------------------------------------------------------------ 5. 全通道不可用：友好报错
def test_stream_all_providers_down_friendly_error():
    async def go():
        router = make_router(provider("primary", FakeCompletions(), broke=True), provider("ollama", FakeCompletions(), broke=True))
        async with chat_client(router) as c:
            r = await c.post("/chat/stream", json={"question": "全挂测试", "request_id": "req-down-1"})
            frames = parse_sse(r.text)

        assert [f["event"] for f in frames] == ["error"]
        err = frames[0]["data"]
        assert err["error_code"] == "AI_SERVICE_UNAVAILABLE"
        assert err["message"] == mr.FRIENDLY_MESSAGE
        assert [t["provider"] for t in err["tried"]] == ["primary", "ollama"]

    asyncio.run(go())


# ------------------------------------------------------------------ 6. 非流式 /chat 两个分支
def test_non_stream_chat_ok():
    async def go():
        comp = FakeCompletions(reply="  结构化路径的回答。 ")
        router = make_router(provider("primary", comp))
        async with chat_client(router) as c:
            r = await c.post("/chat", json={"question": "非流式测试", "max_tokens": 256})
            body = r.json()

        assert r.status_code == 200 and body["ok"] is True
        assert body["answer"] == "结构化路径的回答。"          # 两端空白被 strip
        assert body["provider"] == "primary" and body["degraded"] is False
        assert body["prompt_tokens"] == 11 and body["completion_tokens"] == 7
        assert body["history_used"] == 0

    asyncio.run(go())


def test_non_stream_chat_empty_content():
    async def go():
        router = make_router(provider("primary", FakeCompletions(reply="   ")))
        async with chat_client(router) as c:
            body = (await c.post("/chat", json={"question": "非流式空正文"})).json()

        assert body["ok"] is False
        assert body["error"]["error_code"] == "EMPTY_CONTENT"
        assert body["degraded"] is False

    asyncio.run(go())


# ------------------------------------------------------------------ 7. 路由杂项：/health / 页面 / 校验 / prompt 版本
def test_health_and_index():
    async def go():
        router = make_router(provider("primary", FakeCompletions()))
        async with chat_client(router) as c:
            h = (await c.get("/health")).json()
            page = await c.get("/")

        assert h["status"] == "ok"
        assert h["prompt"]["id"] == "system_assistant" and h["prompt"]["versions"]
        assert [p["name"] for p in h["providers"]] == ["primary"]
        assert set(h["breaker"]) == {"fails", "open"}
        assert page.status_code == 200 and "text/html" in page.headers["content-type"]
        assert len(page.text) > 500

    asyncio.run(go())


def test_request_validation_rejects_bad_input():
    async def go():
        router = make_router(provider("primary", FakeCompletions()))
        async with chat_client(router) as c:
            bad = [
                {"question": ""},                    # 空问题
                {"question": "x", "max_tokens": 8},  # 低于下限 16
                {"question": "x", "max_tokens": 4096},  # 高于上限 2048
                {"question": "x", "max_turns": 99},  # 高于上限 20
            ]
            codes = [(await c.post("/chat/stream", json=b)).status_code for b in bad]

        assert codes == [422, 422, 422, 422]

    asyncio.run(go())


def test_prompt_version_is_pinned_into_meta():
    async def go():
        comp = FakeCompletions(stream_items=[chunk("版")])
        router = make_router(provider("primary", comp))
        async with chat_client(router) as c:
            pinned = parse_sse((await c.post(
                "/chat/stream", json={"question": "钉版测试", "prompt_version": "v1"}
            )).text)[0]["data"]
            latest = parse_sse((await c.post(
                "/chat/stream", json={"question": "默认版本测试"}
            )).text)[0]["data"]

        assert pinned["prompt"]["version"] == "v1"
        assert latest["prompt"]["version"] == chat.PROMPTS.latest("system_assistant")

    asyncio.run(go())
