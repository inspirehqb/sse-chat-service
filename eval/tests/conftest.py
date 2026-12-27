"""pytest 公共配置：把两个服务目录与 eval 目录加进 sys.path。

- services/api（app.py / obs.py / run_api.py）→ 被测对象 1（Agent API）
- services/chat（server.py / model_router.py / context.py / prompt_store.py + prompts/ + static/）→ 被测对象 2（流式对话服务）
- eval（eval_gate.py）

默认按仓库相对位置找（eval 与 services 同级）；在容器里跑测试时用环境变量覆盖：
  EVAL_ROOT=eval 所在目录（或挂载点），EVAL_API_SRC=api 服务目录，EVAL_CHAT_SRC=chat 服务目录
"""
import os
import sys
from pathlib import Path

ROOT = Path(os.environ.get("EVAL_ROOT") or Path(__file__).resolve().parents[1])      # eval/
REPO = ROOT.parent                                                                   # 仓库根
API = Path(os.environ.get("EVAL_API_SRC") or (REPO / "services" / "api"))
CHAT = Path(os.environ.get("EVAL_CHAT_SRC") or (REPO / "services" / "chat"))

for p in (str(ROOT), str(API), str(CHAT)):
    if p not in sys.path:
        sys.path.insert(0, p)
