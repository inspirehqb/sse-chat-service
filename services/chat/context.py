"""上下文管理（滑窗 + 字符预算）。

默认只启用滑窗：在服务端做、零额外调用、结果可预测。
摘要压缩（多一次模型调用、有损）与外部检索（RAG）不在本服务内，留给上层编排。
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass
class ContextConfig:
    max_turns: int = 6      # 最多保留最近 N 轮（user+assistant 算一轮）
    max_chars: int = 4000   # 历史总字符预算，从最新往回装，超了丢最老的


def trim_history(history: list[dict], cfg: ContextConfig | None = None) -> list[dict]:
    """把历史裁成：最近 max_turns 轮、总长 ≤ max_chars、且第一条一定是 user。"""
    cfg = cfg or ContextConfig()

    # 1) 按 user 消息切分成"轮"
    turns: list[list[dict]] = []
    buf: list[dict] = []
    for m in history:
        if m.get("role") == "user" and buf:
            turns.append(buf)
            buf = []
        buf.append({"role": m.get("role", "user"), "content": str(m.get("content", ""))})
    if buf:
        turns.append(buf)

    # 2) 只留最近 max_turns 轮
    turns = turns[-cfg.max_turns:] if cfg.max_turns > 0 else []

    # 3) 从最新往回装，超字符预算就停（丢掉更早的整轮）
    kept: list[dict] = []
    used = 0
    for turn in reversed(turns):
        turn_chars = sum(len(m["content"]) for m in turn)
        if kept and used + turn_chars > cfg.max_chars:
            break
        kept = turn + kept
        used += turn_chars

    # 4) 保证开头是 user（否则孤儿 assistant 消息有些模型会报错）
    while kept and kept[0]["role"] != "user":
        kept.pop(0)
    return kept


def build_messages(
    system_text: str,
    history: list[dict],
    question: str,
    cfg: ContextConfig | None = None,
) -> list[dict]:
    """system（版本化 prompt 渲染结果）+ 裁剪后的历史 + 本次问题。"""
    return [{"role": "system", "content": system_text}] + trim_history(history, cfg) + [
        {"role": "user", "content": question}
    ]
