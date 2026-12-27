# syntax=docker/dockerfile:1
FROM python:3.12-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    TZ=Asia/Shanghai

WORKDIR /app

# 1) 依赖层前置：只有 requirements.txt 变了这层才重建
# 可选构建参数：网络慢时用国内镜像，例如 --build-arg PIP_INDEX_URL=https://mirrors.aliyun.com/pypi/simple/
ARG PIP_INDEX_URL=https://pypi.org/simple
COPY requirements.txt .
RUN pip install --no-cache-dir -i "$PIP_INDEX_URL" -r requirements.txt

# 2) 业务代码层：改代码只重建这一层
COPY app.py obs.py run_api.py ./
COPY ui ./ui
RUN mkdir -p /app/data && useradd -m -u 10001 app && chown -R app:app /app
USER app

EXPOSE 8123
HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 \
  CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8123/health', timeout=2).status==200 else 1)"

# exec 形式：uvicorn 是 1 号进程，能收到 SIGTERM 做优雅关闭
CMD ["uvicorn", "run_api:app", "--host", "0.0.0.0", "--port", "8123"]
