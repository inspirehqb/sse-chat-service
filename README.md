# sse-chat-service

面向大模型应用的两个可上线服务 + 一套可复现的评测门禁：

- **`services/chat`：SSE 流式对话服务**（FastAPI + 多通道降级 + 熔断 + 版本化 Prompt）
- **`services/api`：Agent API**（FastAPI + Redis 缓存 / 限流 / 幂等 / 任务队列 + JWT + 自建三支柱可观测 + 成本核算）
- **`eval`：评测门禁**（pytest 单测 → 规则判定评测集 → 阈值门禁 → 棘轮基线）
- **`bench`：压测与实测脚本**（并发压测、降级耗时、成本与消融实验），原始输出全部留在仓库里

模型统一走 `deepseek-flash`，所有数字均来自本仓库 `bench/`、`eval/reports/` 里的真实运行记录。

---

## 1. 整体结构

```
浏览器 / 调用方
     │
     ├── POST /chat/stream ──► chat-service :8011 ──► 主通道 deepseek-flash
     │        (SSE 流式)                               ├─► 备用通道（可选）
     │                                                 └─► 本地 Ollama（降级兜底）
     │
     └── POST /v1/ask ──────► Agent API :8123 ──► Redis（响应缓存 / 限流 / 幂等 / 任务队列）
              (JSON 同步)              │             └─► 并发闸门 asyncio.Queue ──► deepseek-flash
                                       │
                                       └─► 可观测：Span 落盘 JSONL + /v1/metrics + /ui 看板 + /v1/cost 成本
```

- **为什么拆成两个服务**：流式对话追求首字延迟与「断流也要有兜底」，链路短、无状态；Agent API 需要鉴权、缓存、限流、异步任务、成本与链路追踪，是一套完整的线上工程化外壳。两者各自独立部署、独立回滚。
- **为什么用 SSE 不用 WebSocket**：对话是单向「服务端不断推 token」的场景，SSE 走普通 HTTP，天然穿透代理与网关、断线重连语义简单、前端一个 `EventSource` 就能消费；双向交互需求才需要 WebSocket。

## 2. 目录

```
services/
  chat/                 流式对话服务
    server.py           端点：GET /、GET /health、POST /chat、POST /chat/stream
    model_router.py     多通道路由：超时 + 指数退避 + 熔断 + 降级链 + 统一错误码
    context.py          上下文管理：滑窗（默认 6 轮）+ 字符预算
    prompt_store.py     Prompt 版本化：版本目录 + 变量渲染 + sha + 按环境变量钉版
    prompts/system_assistant/{v1.md,v2.md}
    static/index.html   调试用前端（流式输出、通道/版本展示）
    Dockerfile          python:3.12-slim、非 root（uid 10001）、HEALTHCHECK、exec 形式 CMD
  api/                  Agent API
    app.py              HTTP 层：鉴权 / 缓存 / 限流 / 幂等 / 队列 / 任务 / 可观测接口
    obs.py              可观测与成本：Trace/Span、指标、价目表、日预算
    run_api.py          启动入口（读环境变量生成 Settings）
    serve.py            本地/压测用：从环境变量 JSON 装配 Settings
    mini_redis.py       迷你 Redis 服务端（真 TCP + RESP 协议，无 Docker 时用作压测后端）
    ui/                 可观测看板（单页 HTML）
    Dockerfile
deploy/
  docker-compose.chat.yml   流式对话服务（:8011）
  docker-compose.api.yml    Agent API + Redis（:8123）
  Makefile                  build / up / down / ps / logs / test / gate-real
eval/
  eval_gate.py        评测门禁：规则判定、阈值比较、报告渲染、历史追加
  baseline.json       历史留档 + 阈值定义 + 上次通过结果（棘轮基线）
  eval_sets/          minimal_20.jsonl / full_50.jsonl
  eval_history.csv    每次门禁运行的历史记录
  tests/              pytest 单测：test_units.py、test_chat_stream.py
  ci/run_ci.sh|ps1    一键门禁（本地与 CI 跑同一条命令）
  reports/            历次单测与门禁报告留档
bench/
  bench_chat.py       对话服务并发压测（--url --n --concurrency --max-tokens --degrade）
  bench_api.py        Agent API 全链路实测（鉴权/幂等/缓存/限流/队列/压测/真实模型）
  bench_obs.py        可观测与降本实测（缓存 / 短路 / 裁剪 / 约束 / 消融）
  out_*.txt / *.json  上述脚本的原始输出
docs/GLOSSARY.md      术语表
.github/workflows/eval.yml   CI 流水线（单测 → 最小集门禁 → 夜间全集）
```

## 3. 快速开始

### 3.1 准备密钥

两个服务各自读自己目录下的 `.env`（不进镜像）：

```bash
cp services/chat/.env.example services/chat/.env   # 填 LLM_API_KEY
cp services/api/.env.example  services/api/.env     # 填 LLM_API_KEY
```

`services/api/.env` 关键项：`LLM_MODEL=deepseek-flash`、`LLM_MODE=real`（压测可改 `sim` 走模拟模型）、`REDIS_URL`、`OBS_ENABLED`、`OBS_DATA_DIR`、`OBS_UI_DIR`、`API_CACHE_TTL`。

### 3.2 Docker 启动

```bash
# 流式对话服务 → http://<host>:8011
docker compose -f deploy/docker-compose.chat.yml up -d --build

# Agent API + Redis → http://<host>:8123
docker compose -f deploy/docker-compose.api.yml up -d --build

# 国内网络构建慢可加镜像
# --build-arg PIP_INDEX_URL=https://mirrors.aliyun.com/pypi/simple/
```

### 3.3 本地直跑

```bash
cd services/chat && python server.py                                   # 127.0.0.1:8011
cd services/api  && LLM_MODE=real python -m uvicorn app:app --port 8123
```

### 3.4 调一下

```bash
# 流式对话（SSE：meta → token* → done | error）
curl -N -X POST http://127.0.0.1:8011/chat/stream \
  -H 'Content-Type: application/json' \
  -d '{"question":"用一句话解释什么是熔断","max_tokens":256}'

# 非流式
curl -s -X POST http://127.0.0.1:8011/chat \
  -H 'Content-Type: application/json' -d '{"question":"你是谁"}'

# Agent API：先换 JWT，再问
TOKEN=$(curl -s -X POST http://127.0.0.1:8123/v1/auth/token \
  -H 'Content-Type: application/json' -d '{"user":"alice","ttl_seconds":600}' | python -c "import sys,json;print(json.load(sys.stdin)['token'])")
curl -s -X POST http://127.0.0.1:8123/v1/ask \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"question":"CVE-2024-1001 是什么漏洞","request_id":"req-demo-1"}'

# 可观测：指标 / 成本 / 单个链路 / 看板
curl -s http://127.0.0.1:8123/v1/metrics | head -30
curl -s http://127.0.0.1:8123/v1/cost
curl -s http://127.0.0.1:8123/v1/traces/<trace_id>
# 浏览器打开 http://127.0.0.1:8123/ui
```

### 3.5 故障注入与降级验证

```bash
# 主通道强制不可用，验证降级到本地 Ollama（需本机有 ollama 并配好 OLLAMA_BASE_URL）
cd services/chat && FORCE_PRIMARY_BROKEN=1 python server.py
```

### 3.6 跑测试与门禁

```bash
cd eval
pip install -r requirements-dev.txt
python -m pytest tests -q                      # 26 个用例，零 Token
python eval_gate.py --set minimal --dry-run    # 校验基线 + 评测集格式

bash ci/run_ci.sh                              # 一键门禁：单测 + dry-run
bash ci/run_ci.sh --real --base http://192.168.164.128:8123   # 单测 + 真跑 20 条（会产生 Token 费用）
```

## 4. 流式对话服务

### 4.1 端点与事件约定

| 端点 | 作用 |
| --- | --- |
| `GET /` | 调试页面（流式输出、通道与 Prompt 版本展示） |
| `GET /health` | 健康检查：当前 Prompt 最新版本、各通道状态、熔断状态 |
| `POST /chat` | 非流式，返回 JSON，带降级 |
| `POST /chat/stream` | SSE 流式，带降级 |

`POST /chat/stream` 请求体：`question`、`history`、`request_id`（追踪）、`prompt_version`（不传用 latest 或环境变量钉版）、`max_tokens`（16–2048，默认 256）、`max_turns`（0–20，默认 6）。

SSE 事件（`data` 一律是 JSON，避免 token 里的换行把帧切坏）：

- `meta`：`provider`、`model`、`degraded`、`ttft_ms`、`prompt{prompt_id,version,sha}`、`tried[...]`
- `token`：`{"i":1,"text":"..."}` 逐片
- `done`：`tokens`、`ttft_ms`、`elapsed_ms`、`provider`、`model`、`degraded`
- `error`：`error_code` + 说明（`EMPTY_CONTENT` / `STREAM_INTERRUPTED` / `AI_SERVICE_UNAVAILABLE`）

### 4.2 路由、熔断与降级

`model_router.py` 把每个上游通道包成 `Provider`，统一做：

1. **单通道超时** + 可重试错误（5xx / 超时 / 连接失败）走**指数退避**重试；
2. **熔断**：连续失败到阈值 → 打开熔断，短路掉后续请求，冷却后半开试探，恢复即关闭；
3. **降级链**：主通道彻底不可用 → 备用通道 → 本地 Ollama，任一跳可用即返回，并在 `meta` 里标 `degraded=true` 与前置失败通道的耗时明细；
4. **空内容也算失败**：模型返回空内容直接给 `EMPTY_CONTENT` 并触发降级，不把空答案当成功；
5. **流中断保护**：吐了一半断流 → 收尾为 `STREAM_INTERRUPTED`，前端能区分「没开始」和「中途断了」。

### 4.3 Prompt 版本化

`prompt_store.py` 按 `prompts/<id>/v<版本>.md` 管理模板：文件头声明变量与元信息，渲染时只传该版本声明过的变量（多传报错、少传缺省）。每个响应都带 `prompt{version,sha}`，可追溯是哪版提示词产出的结果；环境变量 `PROMPT_VERSION_SYSTEM_ASSISTANT=v1` 可把线上钉到指定版本，发新版本不需要改代码。

### 4.4 上下文管理

`context.py`：只启用滑窗（默认最近 6 轮）+ 总字符预算 4000，超预算从最老的消息开始裁剪。刻意不做摘要压缩——短对话场景滑窗足够，加摘要会引入额外一次模型调用和不可控误差；长会话压缩与外部检索交给上层编排。

## 5. Agent API

### 5.1 端点

| 端点 | 说明 |
| --- | --- |
| `GET /health` | 模型、llm_mode、Redis 类型、worker 数、队列上限 |
| `POST /v1/auth/token` | 签发 HS256 JWT（`user` + `ttl_seconds`） |
| `POST /v1/ask` | 主问答：鉴权 → 幂等 → 缓存 → 限流 → 并发闸门 → 模型 |
| `POST /v1/tasks` | 提交异步任务（202 + task_id），后台 worker 消费 |
| `GET /v1/tasks/{task_id}` | 查任务结果（只允许本人） |
| `GET /v1/stats`、`/v1/cache/ttl` | 运行统计、缓存 TTL |
| `GET /v1/metrics` | Prometheus 文本格式指标 |
| `GET /v1/cost` | 累计成本（微元整数，避免浮点误差） |
| `GET /v1/traces/{trace_id}` | 单条链路的所有 Span |
| `GET /ui` | 可观测看板 |

### 5.2 工程化能力

- **鉴权**：HS256 JWT，统一 `Bearer`，缺 token / 签名错 / 过期分别 401 并带 `WWW-Authenticate`。
- **幂等**：`(user, request_id)` 为键，重复请求直接回放上次结果并标 `replayed=true`，不会重复调模型、重复扣费。
- **响应缓存**：同用户同问题的答案缓存在 Redis，`API_CACHE_TTL` 控制 TTL；`no_cache=true` 可绕过（做实验时用）。缓存键包含用户与规范化后的问句，避免跨用户串答案。
- **限流**：按用户滑窗计数（`API_RATE_LIMIT` / `API_RATE_WINDOW`），超限 429。
- **并发闸门**：`asyncio.Queue` + 固定 worker 数（`API_WORKERS`）限制同时在跑的模型调用；队列满直接拒绝（`task_rejected_queue_full`），不把请求无限堆在内存里。
- **异步任务**：`POST /v1/tasks` 入队即返回 202，结果写回 Redis，`GET /v1/tasks/{id}` 轮询；任务记录带用户归属，越权查不到。
- **Redis 不可用降级**：Redis 连不上时服务仍能起来，相关能力（缓存/限流/幂等）自动降级，不影响问答主路径。
- **启动即校验模型**：`app.py` 启动时若 `LLM_MODEL` 不是 `deepseek-flash` 直接退出，杜绝误配高价模型把费用打爆。
- **成本**：所有调用按价目表换算成**微元**整数累计（`OBS_DAILY_BUDGET_YUAN` 控制日预算），`/v1/cost` 与看板都能看到每请求 / 每模型调用的平均成本。
- **三支柱可观测**：每次请求生成 trace，落地 JSONL Span（HTTP 请求、模型调用、缓存、限流等），同时产出 Prometheus 指标与单页看板；`trace_completeness` 用于校验每次主请求都拿到了 `http.request` Span。
- **本地压测后端**：`mini_redis.py` 实现了一个迷你 RESP 服务端（真 TCP + 真 `redis-py` 客户端），无 Docker 环境下也能压出真实网络开销；`fakeredis` 作为备用。

## 6. 评测门禁

`eval/eval_gate.py` 把「跑评测 → 判阈值 → 出报告 → 记历史 → 更新基线」串成一条命令：

- **第 1 层**：pytest 单测（26 个用例），零 Token、秒级，覆盖成本换算、缓存/限流/幂等/队列、流式事件序列、降级、Prompt 版本化等。
- **第 2 层**：`eval_gate.py --set minimal --real`，拿 20 条最小集真打 Agent API，按 `baseline.json` 的 9 条阈值判定，任何一条越界即 exit 1 阻断。
- **棘轮基线**：通过后把本次指标写进 `last_accepted`，下次只允许变好不允许悄悄变差。
- **历史留档**：每次运行追加一行到 `eval_history.csv`，失败也会出报告，方便看怎么挂的。
- **CI**：`.github/workflows/eval.yml` 三个 job——单测；最小集真跑（PR/push，需在 Secrets 配 `LLM_API_KEY`，没配则降级成 dry-run）；夜间全集 50 条。本地与 CI 跑的是同一条 `eval/ci/run_ci.sh`。

`baseline.json` 的 `recorded` 段留着历史实测数据（对话服务压测、Agent API 压测、Agent API 成本），只做趋势参照，不参与实时判定——每项都标了日期与口径。

## 7. 实测结果

### 7.1 流式对话（`bench/out_*.txt`）

| 场景 | 结果 |
| --- | --- |
| `POST /chat/stream`，`max_tokens=800` | 57 个 SSE 事件 / 3462 字节；TTFT 357.5 ms，共 55 tokens，总耗时 632.8 ms |
| `POST /chat`，`max_tokens=400` | 788.9 ms 返回 |
| `POST /chat/stream`，`max_tokens=100` | 返回空内容 → 触发 `EMPTY_CONTENT`（模型对过小的输出上限可能直接给空，建议 ≥128） |
| `GET /` | 200，7425 字节 |
| 100 并发 × 100 请求（`max_tokens=64`） | 成功 99 / 失败 1（1.0%，`AI_SERVICE_UNAVAILABLE`）；QPS 18.9，总墙钟 5.28 s；TTFT P50/P95/P99 = 1681 / 2029 / 2889 ms；平均输出 62 tokens；降级 0 次 |
| 同上，`max_tokens=90` | 成功 90 / 失败 10，失败全是 `EMPTY_CONTENT` —— 说明此时的瓶颈是模型的空返回而不是服务扛不住 |
| 同上，`max_tokens=128` | 成功 94 / 失败 6；TTFT P50/P95/P99 = 1176 / 1882 / 16638 ms；QPS 5.9；平均输出 78 tokens |
| 降级切换耗时（`FORCE_PRIMARY_BROKEN=1`） | 冷启动 1334 ms（失败通道 457 ms + 本地模型首 token 876.9 ms）；预热后 519 ms |

结论：`max_tokens` 越小，模型越容易返回空内容从而触发降级逻辑，这属于「参数与模型行为的耦合」，压测脚本必须把失败原因分桶看（`AI_SERVICE_UNAVAILABLE` 与 `EMPTY_CONTENT` 是两回事），否则会把模型空返回误判成服务不稳定。

### 7.2 Agent API 压测与成本（`bench/out_api.txt`、`bench/out_obs.txt`）

| 场景（sim 模型固定 200 ms，100 并发 × 200 请求） | P50 | P95 | 错误 | 模型调用次数 |
| --- | --- | --- | --- | --- |
| 热缓存 | 573.7 ms | 1605.3 ms | 0 | **1**（其余全部命中缓存） |
| 冷缓存，并发峰值压到 10 | 2055.4 ms | 2289.8 ms | 0 | 200 |
| 冷缓存，不限并发 | 482.7 ms | 821.8 ms | 0 | 200（模型并发峰值 85，无闸门保护） |

- 热缓存把 200 次请求的模型调用压到 1 次；冷缓存时闸门压到 10 虽然延迟变长，但把 85 的瞬时并发峰值挡住了，不会把上游打到限流。
- 真实模型全流程实测：119 次请求、53 次模型调用、输入 5535 tokens / 输出 20213 tokens、总成本 43197 微元（¥0.043197）；平均每 HTTP 请求 363 微元、每模型调用 815 微元；HTTP P95 4143.7 ms，模型 P95 5505 ms；混合负载缓存命中率 24.4%。
- 单点降本手段实测：缓存（1 冷 + 5 热 → 省 83.3%）、FAQ 规则短路（8/8 命中，0 tokens）、上下文裁剪（输入省 17.6%）、输出约束（输出省 66.7%）。

### 7.3 门禁结果（`eval/reports/gate_pass.txt`）

20 条最小集真跑，`pass_rate=1.0`，热缓存 P95 4.3 ms，整体 P95 2851.1 ms，缓存命中率 1.0，链路完整性 1.0，平均每请求 299.7 微元，平均每模型调用 599.4 微元，模型错误率 0 → 9 条阈值全部 PASS，退出码 0。pytest 26 个用例全绿。

### 7.4 镜像

`chat-service:20261227` 159 MB，16 s 内变成 healthy；容器内非 root（uid 10001）、`TZ=Asia/Shanghai`、HEALTHCHECK 每 15 s 打 `/health`、`CMD` 用 exec 形式保证 uvicorn 是 1 号进程能收 `SIGTERM` 优雅退出。

## 8. 设计取舍

| 决策点 | 选择 | 理由 |
| --- | --- | --- |
| 流式协议 | SSE（Server-Sent Events） | 单向推流够用；走普通 HTTP，穿透网关，前端 `EventSource` 直接消费；双向交互才用 WebSocket |
| 流式实现 | FastAPI 新版 `fastapi.sse.EventSourceResponse` | 事件对象化，`event`/`id`/`data` 由框架按规范拼帧，不用手拼字符串 |
| 模型调用 | 统一 OpenAI 兼容接口 | 主/备/Ollama 三通道同一套客户端，换供应商只改 base_url 与 model |
| 失败归类 | 空内容当失败、流中断单独错误码 | 「返回了」不等于「答对了」；前端与告警需要区分没开始 / 中间断 |
| 幂等键 | `(user, request_id)` | 只按 request_id 会在多用户间互相回放；只按 user 不能重试不同请求 |
| 缓存键 | 用户 + 规范化问句 + Prompt 版本 | 提示词版本变了还回旧缓存会导致答案与版本不一致；键写错会让命中率直接掉到 0 |
| 限流与并发闸门分开 | 限流管「谁能用多少」，闸门管「上游同时跑几个」 | 两件事，混一起会出现「限流没超但上游已被打挂」 |
| 成本单位 | 微元整数 | 浮点累加会有误差，分以下精度也需要；展示时再转元 |
| 评测 | 规则判定 + 硬阈值 + 棘轮基线 | 不依赖主观打分模型，零额外成本，能在 CI 里稳定复现；失败带明细可直接定位哪一问 |
| 镜像 | slim 基础镜像、依赖层前置、非 root、exec CMD | 小体积、改代码只重建业务层、最小权限、能优雅关闭 |
| 启动校验模型名 | 不是 `deepseek-flash` 直接退出 | 配错模型名比报错更难发现，费用可能翻几十倍 |

## 9. 已知局限

1. 单机单实例，状态全在 Redis 与本地 JSONL 里，没做多副本与数据分片；真上线需要把任务队列换成独立队列服务、Span 写到集中存储。
2. JWT 签发端点只验用户名，没接真实账号体系（SSO / 账密）；生产应由统一认证服务签发，本服务只校验。
3. 成本价目表是示例价，需按供应商最新报价维护；`OBS_DAILY_BUDGET_YUAN` 只做累计与告警，不做硬拦截。
4. 评测门禁是规则判定（关键词 / 特征 / 拒绝行为），适合做回归防线，不适合评价答案质量；质量维度（忠实度、相关性）需要另外的评测链路。
5. 对话服务的上下文只做滑窗，不做摘要压缩；超长会话的 token 成本会线性上升。
6. 压测脚本里的模拟模型是固定延迟（200 ms / 按 token 数计），只能验证服务的并发行为，不能代表真实模型的延迟分布。

## 10. 术语表

完整术语表见 [docs/GLOSSARY.md](docs/GLOSSARY.md)。常用几个：

- **SSE（Server-Sent Events，服务端推送事件）**：基于 HTTP 的单向流式推送协议
- **TTFT（Time To First Token，首字延迟）**：请求发出到收到第一个 token 的时间
- **P95（第 95 百分位延迟）**：95% 的请求快于这个值
- **熔断（Circuit Breaker）**：失败到阈值后短路请求、冷却后半开试探的稳定性模式
- **JWT（JSON Web Token，JSON 网络令牌）**：自包含的签名凭证
- **Span（链路片段）**：一次链路追踪里的单个操作记录
- **微元（μ元）**：百万分之一元，用于整数化成本累计

## 11. License

MIT
