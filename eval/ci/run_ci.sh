#!/usr/bin/env bash
# 一键门禁：第 1 层 pytest 单测（零 Token，秒级）→ 第 2 层 eval_gate（dry-run 或 --real）
# CI（Continuous Integration，持续集成）平台只负责调用这一条命令；本机 / 虚拟机 / GitHub（代码托管平台）
# Actions 跑的都是它。
#
# 用法：
#   bash eval/ci/run_ci.sh                             # 单测 + dry-run（常态，零费用）
#   bash eval/ci/run_ci.sh --real                      # 单测 + 真跑 minimal 20 条（默认打 http://127.0.0.1:8123）
#   bash eval/ci/run_ci.sh --real --set full --base http://192.168.164.128:8123
# 环境变量：
#   PYTHON=...            指定解释器（默认自动找：venv → python3 → python）
#   REQUIRE_PYTEST=1      第 1 层跑不了时直接失败（CI 里用）；默认允许降级到容器里跑
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"            # eval/
REPO="$(cd "$ROOT/.." && pwd)"            # 仓库根
API="$REPO/services/api"                  # Agent API 目录
CHAT="$REPO/services/chat"                # 流式对话服务目录

MODE="dry-run"
SET_NAME="minimal"
BASE="${EVAL_BASE:-http://127.0.0.1:8123}"
GATE_EXTRA=()

while [ $# -gt 0 ]; do
  case "$1" in
    --real) MODE="real" ;;
    --dry-run) MODE="dry-run" ;;
    --set) shift; SET_NAME="$1" ;;
    --base) shift; BASE="$1" ;;
    --override) shift; GATE_EXTRA+=("--override" "$1") ;;
    -h|--help) sed -n '2,14p' "$0"; exit 0 ;;
    *) echo "[run_ci] 未知参数：$1" >&2; exit 2 ;;
  esac
  shift
done

# ---- 选解释器
PY="${PYTHON:-}"
if [ -z "$PY" ]; then
  for cand in "$ROOT/.venv/Scripts/python" "$ROOT/.venv/bin/python" python3 python; do
    if [ -x "$cand" ] || command -v "$cand" >/dev/null 2>&1; then PY="$cand"; break; fi
  done
fi
if [ -z "$PY" ]; then echo "[run_ci] 找不到 Python 解释器（可用 PYTHON=... 指定）" >&2; exit 2; fi
echo "[run_ci] 解释器：$PY"
echo "[run_ci] 门禁目录：$ROOT  模式：$MODE  评测集：$SET_NAME"

rc=0
echo "─────────────────────────────────────────────────────────────────────────"
echo "[run_ci] 第 1 层：pytest 单测（零 Token）"
if "$PY" -m pytest --version >/dev/null 2>&1; then
  ( cd "$ROOT" && "$PY" -m pytest tests -q )
  rc=$?
elif command -v docker >/dev/null 2>&1 && docker image inspect agent-api:20261227 >/dev/null 2>&1; then
  # 系统 python 没装 pytest/fastapi：借已构建的 API 镜像跑单测（不污染镜像，只读挂载）
  echo "[run_ci] 本机 python 没有 pytest，改用容器跑第 1 层（agent-api:20261227）"
  # 注意 1：镜像里 openai 3.x 带的是 httpx2，FastAPI（Python 异步 Web 框架）的 TestClient 仍要 httpx，所以两个都补装
  # 注意 2：流式对话服务要 import dotenv / tenacity，镜像里没有 → 一并补装
  # 注意 3：services/chat 里的 .env 是宿主机上传的密钥文件（root 0600），容器内普通用户读不了，
  #         load_dotenv() 会直接 PermissionError；所以只把 /chat/* 拷到容器内 /tmp/chat
  #         （glob 不含点文件，.env 自然不会带上；测试不需要它）
  docker run --rm --entrypoint sh \
    -v "$ROOT:/eval:ro" -v "$API:/app:ro" -v "$CHAT:/chat:ro" \
    -e EVAL_ROOT=/eval -e EVAL_API_SRC=/app -e PYTHONDONTWRITEBYTECODE=1 \
    -w /tmp agent-api:20261227 \
    -c "mkdir -p /tmp/chat && cp -r /chat/* /tmp/chat/ && pip install -q --no-cache-dir --no-warn-script-location -i '${PIP_INDEX_URL:-https://pypi.org/simple}' pytest==9.2.0 httpx==0.29.0 python-dotenv==1.2.4 tenacity==9.2.1 && EVAL_CHAT_SRC=/tmp/chat python -m pytest /eval/tests -q -p no:cacheprovider"
  rc=$?
else
  echo "[run_ci] 跳过第 1 层：当前解释器没有 pytest（在开发机用 venv 跑，或先构建 agent-api 镜像）"
  if [ "${REQUIRE_PYTEST:-0}" = "1" ]; then
    echo "[run_ci] REQUIRE_PYTEST=1 但第 1 层没跑成 → 失败" >&2
    exit 2
  fi
fi
if [ "$rc" -ne 0 ]; then
  echo "[run_ci] 第 1 层单测失败（exit $rc）→ 阻断，不再跑第 2 层" >&2
  exit "$rc"
fi

echo "─────────────────────────────────────────────────────────────────────────"
if [ "$MODE" = "real" ]; then
  echo "[run_ci] 第 2 层：eval_gate --real（真跑，会调模型产生 Token 费用）→ $BASE"
  "$PY" "$ROOT/eval_gate.py" --set "$SET_NAME" --real --base "$BASE" "${GATE_EXTRA[@]}"
  rc=$?
else
  echo "[run_ci] 第 2 层：eval_gate --dry-run（只校验基线与评测集格式，不联网不花钱）"
  "$PY" "$ROOT/eval_gate.py" --set "$SET_NAME" --dry-run "${GATE_EXTRA[@]}"
  rc=$?
fi
echo "─────────────────────────────────────────────────────────────────────────"
if [ "$rc" -eq 0 ]; then
  echo "[run_ci] 门禁通过（exit 0）"
elif [ "$rc" -eq 1 ]; then
  echo "[run_ci] 门禁拦住（exit 1）——看上面的失败明细：哪一问、期望什么、实际什么"
else
  echo "[run_ci] 脚本 / 环境异常（exit $rc）" >&2
fi
exit "$rc"
