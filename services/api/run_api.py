"""服务启动入口：从环境变量（.env / EnvironmentFile）读运行参数，交给 app.create_app。

为什么不直接 `uvicorn app:app`？
  app.py 末尾的 `app = create_app()` 用的是 Settings() 的默认值（llm_mode="sim"），
  不会读环境变量里的 LLM_MODE。压测时是 bench/bench_api.py 通过 serve.py 传 API_SETTINGS
  才把 llm_mode 设成 real 的；线上服务需要一个同样的配置入口。

环境变量：
  LLM_MODE=real|sim                 默认 sim（压测可复现）；线上 .env 写 real
  API_WORKERS / API_QUEUE_MAX / API_MODEL_CONCURRENCY / API_RATE_LIMIT / API_RATE_WINDOW / API_CACHE_TTL
  REDIS_URL / REDIS_MAX_CONNECTIONS / LLM_MODEL / LLM_BASE_URL / LLM_API_KEY 由 app.py 自己读
"""
import os

from app import Settings, create_app


def _env(name: str, cast, default):
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return cast(raw)


app = create_app(Settings(
    llm_mode=os.getenv("LLM_MODE", "sim").strip().lower(),
    workers=_env("API_WORKERS", int, 3),
    queue_max=_env("API_QUEUE_MAX", int, 100),
    model_concurrency=_env("API_MODEL_CONCURRENCY", int, 10),
    rate_limit=_env("API_RATE_LIMIT", int, 20),
    rate_window=_env("API_RATE_WINDOW", float, 10.0),
    cache_ttl=_env("API_CACHE_TTL", int, 300),
))
