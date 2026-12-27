"""Prompt 文件化 + 版本管理。

目录约定：一个 prompt 一个目录，一个版本一个文件

    prompts/
      system_assistant/
        v1.md
        v2.md

每个文件 = front matter（元数据，--- 开头）+ 正文（模板，变量写成 {{ var }}）。
要点：
  1. prompt 不进代码字符串，进文件 → 能 diff、能 review、能回滚
  2. 版本 = 文件，latest 自动解析，环境变量可钉死某个版本（灰度 / 回滚不改代码）
  3. 变量声明与模板必须一致：模板用了 {{x}} 但元数据没声明 → 加载就报错（fail fast）
  4. 每次渲染产出 meta（prompt_id / version / sha），随调用链写入 trace 与日志，
     线上出问题能回答"这条回答是哪个 prompt 版本产生的"
  5. sha = 正文 sha256 前 8 位：改了正文但没改版本号也能被发现（防"偷偷改 prompt"）
"""

from __future__ import annotations

import hashlib
import os
import re
from dataclasses import dataclass
from pathlib import Path

PROMPTS_DIR = Path(__file__).parent / "prompts"

VAR_RE = re.compile(r"\{\{\s*([A-Za-z_]\w*)\s*\}\}")
VER_FILE_RE = re.compile(r"^v(\d+)\.md$")


class PromptError(RuntimeError):
    """prompt 相关的所有错误基类。"""


class PromptNotFound(PromptError):
    pass


class PromptVariableError(PromptError):
    pass


# ---------------------------------------------------------------------------
# 解析 front matter（不引第三方 YAML 库，只支持本项目用到的子集：
#   标量 key: value / 列表  key: 换行后跟 "- item"）
# ---------------------------------------------------------------------------
def _parse_front_matter(text: str) -> tuple[dict, str]:
    if not text.startswith("---"):
        raise PromptError("prompt 文件缺少 front matter（文件必须以 --- 开头）")
    parts = text.split("---", 2)
    if len(parts) != 3:
        raise PromptError("front matter 格式不对：需要 --- 开头、--- 结束")
    _, fm, body = parts
    meta: dict = {}
    current_list: str | None = None
    for raw in fm.splitlines():
        line = raw.rstrip()
        if not line.strip():
            continue
        stripped = line.lstrip()
        if stripped.startswith("- ") and current_list is not None:
            meta[current_list].append(stripped[2:].strip())
            continue
        if ":" in line:
            key, val = line.split(":", 1)
            key, val = key.strip(), val.strip()
            if val == "":
                current_list = key
                meta[key] = []
            else:
                current_list = None
                meta[key] = val
    return meta, body.strip("\n")


@dataclass(frozen=True)
class PromptTemplate:
    prompt_id: str
    version: str
    body: str
    description: str = ""
    owner: str = ""
    updated: str = ""
    declared_vars: tuple[str, ...] = ()
    changelog: tuple[str, ...] = ()
    path: str = ""
    sha: str = ""

    @property
    def body_vars(self) -> tuple[str, ...]:
        """模板正文里真正用到的变量（去重、排序）。"""
        return tuple(sorted(set(VAR_RE.findall(self.body))))


class PromptRegistry:
    """从目录加载 prompt，负责版本解析、变量校验、渲染。"""

    def __init__(self, root: Path = PROMPTS_DIR) -> None:
        self.root = Path(root)
        self._cache: dict[tuple[str, str], PromptTemplate] = {}
        self._raw_sha: dict[str, str] = {}   # version -> 首次加载时的文件 sha（防热改）

    # ---------------- 版本发现 ----------------
    def versions(self, prompt_id: str) -> list[str]:
        d = self.root / prompt_id
        if not d.is_dir():
            raise PromptNotFound(f"prompt 不存在: {prompt_id}（目录 {d}）")
        found = [p.name for p in d.iterdir() if p.is_file() and VER_FILE_RE.match(p.name)]
        if not found:
            raise PromptNotFound(f"prompt {prompt_id} 目录下没有 v*.md 文件")
        # 按数字排序，而不是字典序 → v10 排在 v2 后面，不会排到 v2 前面
        found.sort(key=lambda n: int(VER_FILE_RE.match(n).group(1)))  # type: ignore[union-attr]
        return [n[:-3] for n in found]

    def latest(self, prompt_id: str) -> str:
        return self.versions(prompt_id)[-1]

    # ---------------- 单个版本加载 ----------------
    def _load(self, prompt_id: str, version: str) -> PromptTemplate:
        key = (prompt_id, version)
        if key in self._cache:
            return self._cache[key]
        path = self.root / prompt_id / f"{version}.md"
        if not path.is_file():
            raise PromptNotFound(f"prompt {prompt_id} 没有版本 {version}（已有: {self.versions(prompt_id)}）")
        text = path.read_text(encoding="utf-8")
        meta, body = _parse_front_matter(text)

        # 元数据与文件名必须自洽，避免"粘贴复制忘改 version"
        if meta.get("id") != prompt_id:
            raise PromptError(f"{path.name}: front matter id={meta.get('id')!r} 与目录 {prompt_id!r} 不一致")
        if meta.get("version") != version:
            raise PromptError(f"{path.name}: front matter version={meta.get('version')!r} 与文件名不一致")

        tpl = PromptTemplate(
            prompt_id=prompt_id,
            version=version,
            body=body,
            description=meta.get("description", ""),
            owner=meta.get("owner", ""),
            updated=meta.get("updated", ""),
            declared_vars=tuple(meta.get("variables", [])),
            changelog=tuple(meta.get("changelog", [])),
            path=str(path),
            sha=hashlib.sha256(body.encode("utf-8")).hexdigest()[:8],
        )

        # fail fast：声明了没用 / 用了没声明，都在加载时报错，不等线上 KeyError
        used, declared = set(tpl.body_vars), set(tpl.declared_vars)
        if used != declared:
            raise PromptError(
                f"{prompt_id}/{version}: 变量声明与正文不一致 | "
                f"正文用了 {sorted(used)}，元数据声明 {sorted(declared)}"
            )
        self._cache[key] = tpl
        return tpl

    # ---------------- 版本解析：显式 > 环境变量钉版 > latest ----------------
    def env_key(self, prompt_id: str) -> str:
        return f"PROMPT_VERSION_{prompt_id.upper()}"

    def resolve_version(self, prompt_id: str, version: str | None = None) -> tuple[str, str]:
        """返回 (最终版本, 来源说明)。source ∈ {explicit, env, latest}。"""
        if version:
            return version, "explicit"
        pinned = os.getenv(self.env_key(prompt_id))
        if pinned:
            return pinned, "env"
        return self.latest(prompt_id), "latest"

    def get(self, prompt_id: str, version: str | None = None) -> PromptTemplate:
        resolved, _ = self.resolve_version(prompt_id, version)
        return self._load(prompt_id, resolved)

    # ---------------- 渲染 ----------------
    def render(self, prompt_id: str, version: str | None = None, **variables) -> tuple[str, dict]:
        resolved, source = self.resolve_version(prompt_id, version)
        tpl = self._load(prompt_id, resolved)
        need, got = set(tpl.body_vars), set(variables)

        missing = sorted(need - got)
        unknown = sorted(got - need)
        if missing:
            raise PromptVariableError(f"{prompt_id}/{resolved} 缺少变量: {missing}（需要 {sorted(need)}）")
        if unknown:
            # 多余变量多半是模板改了、调用方没跟上 → 也让它炸，别静默丢弃
            raise PromptVariableError(f"{prompt_id}/{resolved} 传了模板没用到的变量: {unknown}")

        text = VAR_RE.sub(lambda m: str(variables[m.group(1)]), tpl.body)
        meta = {
            "prompt_id": tpl.prompt_id,
            "version": tpl.version,
            "sha": tpl.sha,
            "resolved_by": source,
            "variables": dict(variables),
        }
        return text, meta
