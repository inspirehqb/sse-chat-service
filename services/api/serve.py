"""压测用启动入口：从环境变量 API_SETTINGS（JSON）读配置，起一个独立进程的 uvicorn 服务。

（压测时把服务放独立进程，避免压测客户端与服务端抢同一个 GIL；也顺便验证了服务可独立部署。）
"""
import json
import os

from app import Settings, create_app

kw = json.loads(os.getenv("API_SETTINGS", "{}"))
app = create_app(Settings(**kw))
