"""sse-chat-service —— 流式对话服务（SSE）。

端点：
  GET  /                前端页面（static/index.html）
  GET  /health          健康检查 + 当前 prompt 最新版本 + 各通道状态 + 熔断状态
  POST /chat            非流式（带降级），返回 JSON
  POST /chat/stream     SSE 流式（带降级）：meta → token* → done | error

SSE 事件约定（data 一律是 JSON，避免 token 里的换行把 SSE 帧搞坏）：
  event: meta   {"provider","model","degraded","ttft_ms","prompt":{prompt_id,version,sha},"tried":[...]}
  event: token  {"i":1,"text":"..."}
  event: done   {"tokens","ttft_ms","elapsed_ms","provider","model","degraded"}
  event: error  {"error_code","message",...}

启动：
  python server.py                        # 127.0.0.1:8011
  FORCE_PRIMARY_BROKEN=1 python server.py # 故障注入：主通道不可用，验证降级到本地 Ollama
"""

from __future__ import annotations

import json
import uuid
from pathlib import Path

from dotenv import load_dotenv
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.sse import EventSourceResponse, ServerSentEvent
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from context import ContextConfig, build_messages
from model_router import build_default_router
from prompt_store import PromptRegistry

load_dotenv()

BASE_DIR = Path(__file__).resolve().parent
PROMPTS = PromptRegistry(BASE_DIR / "prompts")
PROMPT_ID = "system_assistant"
DEFAULT_VARS = {"role": "简洁的中文 AI 助手", "max_sentences": 2}

router = build_default_router()

app = FastAPI(title="sse-chat-service")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)
app.mount("/static", StaticFiles(directory=BASE_DIR / "static"), name="static")


class ChatMessage(BaseModel):
    role: str
    content: str


class ChatRequest(BaseModel):
    question: str = Field(min_length=1, max_length=4000)
    history: list[ChatMessage] = Field(default_factory=list)
    request_id: str | None = Field(default=None, max_length=64, description="幂等/追踪用；不传由服务端生成")
    prompt_version: str | None = Field(default=None, description="不传 = latest 或环境变量钉版")
    max_tokens: int = Field(default=256, ge=16, le=2048)
    max_turns: int = Field(default=6, ge=0, le=20)


def render_system(version: str | None) -> tuple[str, dict]:
    """按版本渲染 system prompt；只传该版本声明过的变量，避免多传报错。"""
    tpl = PROMPTS.get(PROMPT_ID, version)
    variables = {k: DEFAULT_VARS[k] for k in tpl.body_vars if k in DEFAULT_VARS}
    return PROMPTS.render(PROMPT_ID, tpl.version, **variables)


def sse(event: str, payload: dict, event_id: str | None = None) -> ServerSentEvent:
    """data 一律 JSON：token 里可能有换行/空格，raw 直出会把 SSE 帧切坏。"""
    return ServerSentEvent(
        raw_data=json.dumps(payload, ensure_ascii=False),
        event=event,
        id=event_id,
    )


@app.get("/")
async def index():
    return FileResponse(BASE_DIR / "static" / "index.html")


@app.get("/health")
async def health():
    return {
        "status": "ok",
        "prompt": {"id": PROMPT_ID, "latest": PROMPTS.latest(PROMPT_ID), "versions": PROMPTS.versions(PROMPT_ID)},
        "providers": [
            {"name": p.name, "model": p.model, "broke": p.broke, "timeout": p.timeout, "max_attempts": p.max_attempts}
            for p in router.providers
        ],
        "breaker": router.breaker.state(),
    }


@app.post("/chat")
async def chat(req: ChatRequest):
    request_id = req.request_id or f"req-{uuid.uuid4().hex[:8]}"
    system_text, pmeta = render_system(req.prompt_version)
    messages = build_messages(
        system_text,
        [m.model_dump() for m in req.history],
        req.question,
        ContextConfig(max_turns=req.max_turns),
    )
    result = await router.chat(messages, request_id=request_id, prompt_meta=pmeta, max_tokens=req.max_tokens)
    result["history_used"] = len(messages) - 2
    return result


@app.post("/chat/stream", response_class=EventSourceResponse)
async def chat_stream(req: ChatRequest):
    """async generator 路由（FastAPI 0.135+ SSE 的正确写法）。"""
    request_id = req.request_id or f"req-{uuid.uuid4().hex[:8]}"
    system_text, pmeta = render_system(req.prompt_version)
    messages = build_messages(
        system_text,
        [m.model_dump() for m in req.history],
        req.question,
        ContextConfig(max_turns=req.max_turns),
    )

    seq = 0
    async for ev in router.stream_chat(messages, request_id=request_id, prompt_meta=pmeta, max_tokens=req.max_tokens):
        kind = ev.pop("type")
        if kind == "token":
            seq += 1
            yield sse("token", {"i": seq, "text": ev["text"]}, event_id=str(seq))
        else:
            yield sse(kind, ev)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="127.0.0.1", port=8011)
