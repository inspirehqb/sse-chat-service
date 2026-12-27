# 术语表（GLOSSARY）

按类别整理本仓库出现的英文缩写、协议名与指标名。

## 协议与接口

| 缩写 | 全称 | 中文说明 |
| --- | --- | --- |
| SSE | Server-Sent Events | 服务端推送事件，基于 HTTP 的单向流式推送协议 |
| WebSocket | WebSocket | 全双工通信协议，需握手升级，双向推送 |
| HTTP | HyperText Transfer Protocol | 超文本传输协议 |
| JSON | JavaScript Object Notation | JavaScript 对象表示法，轻量数据交换格式 |
| JSONL | JSON Lines | 每行一个独立 JSON 对象的文本格式 |
| RESP | REdis Serialization Protocol | Redis 序列化协议，`mini_redis.py` 实现的即是它 |
| TCP | Transmission Control Protocol | 传输控制协议 |
| CI | Continuous Integration | 持续集成 |
| PR | Pull Request | 合并请求 |
| UTC | Coordinated Universal Time | 协调世界时 |
| CVE | Common Vulnerabilities and Exposures | 通用漏洞披露编号 |
| SSO | Single Sign-On | 单点登录 |

## 身份与鉴权

| 缩写 | 全称 | 中文说明 |
| --- | --- | --- |
| JWT | JSON Web Token | JSON 网络令牌，自包含的签名凭证 |
| HS256 | HMAC-SHA256 | 基于 SHA-256 的哈希消息认证码签名算法 |
| TTL | Time To Live | 存活时间（这里指缓存或令牌的有效期） |
| Bearer | Bearer Token | 携带式令牌，放在 `Authorization: Bearer <token>` 头里 |

## 大模型与推理

| 缩写 | 全称 | 中文说明 |
| --- | --- | --- |
| LLM | Large Language Model | 大语言模型 |
| Token | Token | 词元，模型计费与长度的基本单位 |
| TTFT | Time To First Token | 首字延迟：请求发出到收到第一个 token 的时间 |
| max_tokens | 最大输出 token 数 | 一次回答允许输出的 token 上限 |
| Prompt | Prompt | 提示词，喂给模型的指令与上下文 |
| Ollama | Ollama | 本地模型运行工具，用作降级兜底通道 |
| OpenAI 兼容接口 | OpenAI-compatible API | 与 OpenAI `/chat/completions` 结构一致的调用协议 |

## 架构与稳定性

| 缩写 | 全称 | 中文说明 |
| --- | --- | --- |
| API | Application Programming Interface | 应用程序接口 |
| REST | Representational State Transfer | 表述性状态转移，这里泛指 HTTP JSON 接口 |
| FastAPI | FastAPI | Python 异步 Web 框架 |
| ASGI | Asynchronous Server Gateway Interface | 异步服务器网关接口 |
| uvicorn | uvicorn | ASGI 服务器，跑 FastAPI 应用 |
| JWT 鉴权 | JSON Web Token Authentication | 用签名令牌校验调用方身份 |
| 幂等 | Idempotency | 同一请求重复执行结果一致，这里靠 `(user, request_id)` 回放 |
| 熔断 | Circuit Breaker | 失败累计到阈值就短路，冷却后半开试探的稳定性模式 |
| 指数退避 | Exponential Backoff | 重试间隔逐次翻倍，避免把故障上游打得更死 |
| 降级链 | Fallback Chain | 主通道 → 备用通道 → 本地模型，任一跳可用即返回 |
| 并发闸门 | Concurrency Gate | 限制同时打到上游的请求数，防止打垮上游 |
| 限流 | Rate Limiting | 按用户 / 时间窗限制请求量 |
| 滑窗 | Sliding Window | 只保留最近 N 轮对话的上下文裁剪方式 |
| HEALTHCHECK | Docker Healthcheck | 容器健康检查指令 |
| SIGTERM | Signal Terminate | 终止信号，1 号进程收到后做优雅关闭 |
| exec 形式 CMD | Exec Form CMD | Dockerfile 里 `CMD ["exe","arg"]` 写法，进程直接收信号 |

## 可观测与成本

| 缩写 | 全称 | 中文说明 |
| --- | --- | --- |
| Trace | Trace | 一条完整链路 |
| Span | Span | 链路片段，链路追踪里的单个操作记录 |
| JSONL Span | JSON Lines Span | 每行一个 Span 的落盘文件格式 |
| Prometheus | Prometheus | 开源指标抓取系统，`/v1/metrics` 输出其文本格式 |
| Grafana | Grafana | 指标可视化平台（本项目用自带 `/ui` 单页看板替代） |
| P50 / P95 / P99 | 第 50 / 95 / 99 百分位延迟 | 分别有 50% / 95% / 99% 的请求快于这个值 |
| QPS | Queries Per Second | 每秒请求数 |
| 微元（μ元） | 百万分之一元 | 成本累计单位，用整数避免浮点误差 |
| 三支柱 | Traces / Metrics / Logs | 可观测性三支柱：链路、指标、日志 |
| 消融实验 | Ablation Study | 逐项关掉某个手段，看它对指标的贡献 |

## HTTP 状态码

| 状态码 | 含义 |
| --- | --- |
| 200 | 成功 |
| 202 | 已接受（异步任务入队） |
| 401 | 未通过鉴权（缺 token / 签名错 / 已过期） |
| 404 | 资源不存在（含越权不可见） |
| 429 | 被限流 |
| 503 | 上游不可用（`AI_SERVICE_UNAVAILABLE`） |

## 错误码

| 错误码 | 含义 |
| --- | --- |
| `EMPTY_CONTENT` | 模型返回空内容（如 `max_tokens` 过小） |
| `STREAM_INTERRUPTED` | 流式输出中途断开 |
| `AI_SERVICE_UNAVAILABLE` | 所有通道都不可用，降级链走完仍失败 |
| `task_rejected_queue_full` | 队列已满，任务被拒绝 |
