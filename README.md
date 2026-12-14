# TaskFlow

基于 Go + MySQL + RabbitMQ 的异步任务调度系统，支持任务认领、租约、心跳、
Recovery、指数退避重试、Transactional Outbox、HTTP 创建幂等与业务幂等。

## 进程角色

| 角色 | 启动内容 |
|---|---|
| `all`（默认） | HTTP + Outbox Publisher + MySQL 轮询 Worker + RabbitMQ Consumer + Recovery |
| `api` | HTTP API + Outbox Publisher |
| `worker` | MySQL 轮询 Worker + RabbitMQ Consumer |
| `scheduler` | 仅 Recovery（不依赖 RabbitMQ） |

## 本地开发（不使用 Docker）

```bash
cp .env.example .env      # 填写 TASKFLOW_DSN / TASKFLOW_AMQP_URL
go run ./cmd/taskflow     # 默认 -role=all，HTTP 端口由 .env 配置（示例为 8080）
```

也可以只启动某个角色：

```bash
go run ./cmd/taskflow -role=api
go run ./cmd/taskflow -role=worker
go run ./cmd/taskflow -role=scheduler
```

测试：

```bash
go test ./... -count=1
go vet ./...
```

集成测试需要本机可用的 MySQL 与 RabbitMQ（读取 `.env`），不可用时会明确 SKIP。

## Docker Compose 部署

### 1. 配置

```bash
cp .env.example .env
```

在 `.env` 中至少填写：

```dotenv
MYSQL_ROOT_PASSWORD=...
MYSQL_DATABASE=taskflow
MYSQL_USER=taskflow
MYSQL_PASSWORD=...
RABBITMQ_DEFAULT_USER=taskflow
RABBITMQ_DEFAULT_PASS=...
```

`.env` 已被 `.gitignore` 忽略，不要把真实密码提交到 Git。

### 2. 启动

```bash
docker compose config          # 校验变量与配置
docker compose up -d --build
docker compose ps
```

拓扑：

```
宿主机 :8081 → api
compose 网络:
  api ──────────┐
  worker(N) ────┼── mysql:3306
  scheduler ────┘
  api / worker ─── rabbitmq:5672
```

- 只有 `api` 对宿主机发布 8081。
- MySQL / RabbitMQ 不发布宿主机端口，避免和本机已有服务冲突；
  容器间通过服务名 `mysql`、`rabbitmq` 通信。
- worker / scheduler 不监听任何 HTTP 端口。

### 3. 验证

```bash
curl -X POST http://127.0.0.1:8081/tasks \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: compose-demo-1' \
  -d '{"name":"prime-count","description":"100000"}'

curl http://127.0.0.1:8081/tasks/<id>
```

### 4. 查看日志 / 停止

```bash
docker compose logs -f api worker scheduler
docker compose logs -f mysql rabbitmq

docker compose stop            # 停止容器，保留数据
docker compose down            # 删除容器和网络，保留命名卷
```

> **不要执行 `docker compose down -v`**：会删除 MySQL / RabbitMQ 数据卷。

### 5. 扩容 Worker

```bash
docker compose up -d --scale worker=3
docker compose ps
```

worker 未设置固定 `container_name`，可以自由横向扩容；
任务认领依赖 MySQL 事务与 `FOR UPDATE SKIP LOCKED`，不会重复成功认领。

缩容：

```bash
docker compose up -d --scale worker=1
```

### 6. 访问数据库 / RabbitMQ

```bash
# 进入 MySQL
docker compose exec mysql mysql -u"$MYSQL_USER" -p"$MYSQL_PASSWORD" taskflow

# 健康检查
docker compose exec mysql mysqladmin ping -u"$MYSQL_USER" -p"$MYSQL_PASSWORD"
docker compose exec rabbitmq rabbitmq-diagnostics -q ping

# RabbitMQ 管理界面（如需要，可临时在 compose 中映射 15672）
```

### 7. 数据库 Schema / 迁移

- `migrations/` 下的 SQL 会挂载到 MySQL 容器的
  `/docker-entrypoint-initdb.d`，**只在全新数据卷首次初始化时执行**。
- 文件均为 `CREATE TABLE IF NOT EXISTS`，可重复执行。
- 对已存在数据的 Compose 数据库升级 schema 时，手动执行：

```bash
docker compose exec -T mysql \
  mysql -u"$MYSQL_USER" -p"$MYSQL_PASSWORD" taskflow \
  < migrations/003_create_core_tables.sql
```

### 8. 故障排查

```bash
docker compose ps                       # 容器状态与健康
docker compose logs --tail=100 worker   # Worker 日志
docker compose exec mysql mysqladmin ping -u"$MYSQL_USER" -p"$MYSQL_PASSWORD"
docker compose exec rabbitmq rabbitmq-diagnostics -q ping
lsof -nP -iTCP:8081 -sTCP:LISTEN        # 宿主机 8081 是否被占用
docker compose restart worker           # 重启单个服务
docker compose build --no-cache api     # 重新构建
```

常见问题：

- **8081 被占用**：先停止本机 `go run ./cmd/taskflow` 或其他 8081 进程。
- **api 一直等待**：`depends_on` 要求 mysql / rabbitmq 健康，查看
  `docker compose ps` 与对应日志。
- **任务不执行**：确认 worker 正常、`TASKFLOW_AMQP_URL` 指向 `rabbitmq` 服务名
  （不能是 `localhost`），以及 worker 日志中无持续连库错误。

## 数据隔离说明

Compose 项目名为 `taskflow-stack`，生成的容器与卷不会复用本机已有的
`taskflow-mysql` / `taskflow-rabbitmq` 容器及其 `taskflow-mysql-data` /
`taskflow-rabbitmq-data` 卷。两套环境的数据互不影响。

## 监控（Prometheus + Grafana）

每个 api / worker / scheduler 进程都在容器内监听 `:9090/metrics`。
Compose 不向宿主机发布 worker/scheduler 的 metrics 端口。

| 服务 | 地址 |
|---|---|
| Prometheus | http://127.0.0.1:9091 |
| Grafana | http://127.0.0.1:3001（宿主机 3000 已被占用） |
| Grafana 默认数据源 | 自动 Provisioning 到 `http://prometheus:9090` |
| Dashboard | `TaskFlow Overview`（uid: `taskflow-overview`） |

采集：

- `taskflow-api`、`taskflow-scheduler`：静态 target。
- `taskflow-worker`：`dns_sd_configs` 解析 Compose 服务名 `worker` 的全部
  A 记录，因此 `--scale worker=3` 会得到 3 个独立 target。
- Prometheus / Grafana 使用独立命名卷 `taskflow-stack_prometheus-data`、
  `taskflow-stack_grafana-data`，重启容器不丢历史数据。

本地多进程运行时，每个进程的 metrics 端口需要隔离：

```bash
TASKFLOW_METRICS_ADDR=127.0.0.1:9191 go run ./cmd/taskflow -role=worker
```

指标含义：

- `taskflow_task_duration_seconds` 只统计 Executor 实际执行时间，不包含
  排队/认领等待与数据库提交。
- `taskflow_worker_active_tasks` 是**单进程**正在执行的任务数；
  `sum()` 之后仍不等于 MySQL 中全局 `running` 任务数。
- Counter 是进程内指标，进程重启会重置；查询请使用 `rate` / `increase`。
- RabbitMQ 队列积压需要 exporter，属于下一阶段，Dashboard 中未伪造该指标。

## Worker 轮询与退避

每个 Worker 进程仍有 10 个 poller；本次只改变认领节奏，不改变执行并发数：

- **有任务**：立即连续认领，不再等固定 500ms tick。
- **无任务**：从 `TASKFLOW_WORKER_IDLE_MIN` 开始指数退避，封顶
  `TASKFLOW_WORKER_IDLE_MAX`。
- **数据库错误**：从 `TASKFLOW_WORKER_ERROR_MIN` 开始指数退避，封顶
  `TASKFLOW_WORKER_ERROR_MAX`，避免故障期间忙循环。
- 每个 poller 独立退避；shutdown 时等待循环立即响应 `stop`，不再等完最长退避。

默认值：

```dotenv
TASKFLOW_WORKER_IDLE_MIN=100ms
TASKFLOW_WORKER_IDLE_MAX=1s
TASKFLOW_WORKER_ERROR_MIN=200ms
TASKFLOW_WORKER_ERROR_MAX=5s
```

以上变量均可选；不设置时使用默认值。RabbitMQ Consumer、Lease、Heartbeat、
Recovery、Outbox Publisher 和幂等语义未改变。

## Deep Research V1（宿主机 Python Runner）

TaskFlow Worker 可以执行 `deep-research` 任务：Go 通过
`exec.CommandContext` 启动独立 Python 进程，Python 只调用 GPT Researcher
公共 SDK，不复制上游 Agent。V1 仅在宿主机运行，不改动现有 Go Alpine 镜像。

创建任务时 `description` 必须是 JSON：

```json
{"query":"Large language models in biomedical literature reviews","report_type":"research_report"}
```

宿主机配置（`.env` 或环境变量；四个路径都配置才启用）：

```dotenv
TASKFLOW_RESEARCH_PYTHON=/path/to/gpt-researcher/.venv/bin/python
TASKFLOW_RESEARCH_RUNNER=/path/to/TaskFlow/scripts/research_runner.py
TASKFLOW_RESEARCH_WORKDIR=/path/to/gpt-researcher
TASKFLOW_RESEARCH_REPORTS_DIR=/path/to/TaskFlow/data/deep-research-reports
TASKFLOW_RESEARCH_TIMEOUT=10m
TASKFLOW_RESEARCH_GRACE=5s
```

- Runner 复用 GPT Researcher 仓库的 `.env`（DeepSeek 配置）。检索器由
  `TASKFLOW_RESEARCH_RETRIEVER` 配置，默认 `tavily,pubmed_central`：
  Tavily 负责通用 Web 主题，PubMed Central 保留生物医学全文检索；
  `MAX_SEARCH_RESULTS_PER_QUERY=2`，不启用 `ALLOW_PRIVATE_URLS`。
- Tavily Key 只通过运行时环境变量 `TAVILY_API_KEY` 注入（Compose 从 `.env`
  读取），不写入镜像。Tavily 返回已抽取正文，Runner 走预取内容通道，
  节点不会因本机 DNS 解析结果而绕过 SSRF 校验。
- 报告写入 attempt 专属路径：`task-<id>-attempt-<attempt>.md`，
  先写同目录临时文件再原子替换；完整 Markdown 不进入 stdout/MySQL。
- MySQL `result` 保存紧凑 JSON：`report_path`、`bytes`、`sha256`、
  `duration_ms`、`source_count`。
- Runner 通过 JSONL 向 stdout 输出 started/stage/research_event/completed/error；
  Go 解析并校验完成事件、普通文件和 SHA-256。
- 超时/取消时向 Python 进程组发送 SIGTERM，宽限期后 SIGKILL；仅重试数据库
  状态更新，不重新执行 Executor。
- 测试用 Mock Runner：

```bash
MOCK_MODE=success python3 scripts/mock_research_runner.py < job.json
```

启动宿主机 API（与 Compose 的 8081 隔离）：

```bash
TASKFLOW_PORT=18081 go run ./cmd/taskflow -role=api
```

V1 不支持 Compose/Alpine Worker 内直接运行 Python；独立 Runner Docker 镜像
属于后续评估项。

## Deep Research V2（gRPC 远程执行）

V1 的本地 Python Runner 保留；V2 增加远程 Python Execution Node。
Go Worker 通过 gRPC 调用独立 Node，Node 用独立的 Python 镜像运行 GPT
Researcher。Go Alpine Worker 不安装 Python。

- 协议：`proto/research_node.proto`（SubmitJob/GetJob/CancelJob）。
- 每个 TaskFlow task 在 MySQL `remote_executions` 中有一条稳定绑定：
  `execution_id`、`node_id`、`query_hash`、状态与产物元数据。
- **execution_id 不随 Go Worker 的 attempt 改变**。Worker 失去租约后，
  新 attempt 先读取绑定并 GetJob；远端任务继续运行，不会重复提交。
- SubmitJob 以 execution_id 幂等；同 ID 不同 query/report_type 返回冲突。
- Node 状态落盘（state volume），进程重启时 queued/running 任务标记 failed，
  **不假装断点续跑**；已完成/失败/取消状态保留。
- Node 有界并发（`MAX_CONCURRENT`/`MAX_QUEUED`），容量满时返回
  `RESOURCE_EXHAUSTED`。
- 报告写入共享 volume，Node 返回相对路径；Go 校验文件、大小、SHA-256，
  再走现有 Fencing/CAS 完成落库。
- Go Worker 的 Lease/Heartbeat 与远端执行生命周期解耦；Worker 退出或被杀时
  不取消远端任务，由其他 Worker 接管。
- 本地/Compose 配置示例：

```dotenv
TASKFLOW_REMOTE_RESEARCH=1
TASKFLOW_RESEARCH_NODE_ADDR=research-node:50051
TASKFLOW_RESEARCH_NODE_ID=node-1
TASKFLOW_REMOTE_REPORTS_DIR=/reports
TASKFLOW_REMOTE_RPC_TIMEOUT=10s
TASKFLOW_REMOTE_POLL_INTERVAL=2s
TASKFLOW_REMOTE_JOB_TIMEOUT=10m
TASKFLOW_REMOTE_CANCEL_TIMEOUT=5s
```

Compose 新增 `research-node` 服务、`deep-research-reports` 共享卷和
`research-node-state` 状态卷；不映射 Docker socket，API Key 通过
`env_file: ../gpt-researcher/.env` 在运行时注入。Node 镜像见
`deploy/research-node/Dockerfile`。

Mock Agent 测试：

```bash
# Compose override 示例：AGENT_MODE=mock、MOCK_MODE=success
docker compose -f compose.yaml -f compose.mock.yaml up -d research-node
```

## V3：用户认证、多用户隔离与 Redis 限流

V3 在现有任务系统上增加账号体系，不修改 Lease / Heartbeat / Fencing /
Recovery / Outbox / gRPC 远程执行协议。Worker 与 Scheduler 仍只按 task ID
工作，不依赖浏览器 Session。

### 数据库迁移

- `migrations/006_users_and_task_ownership.sql`：新增 `users`，为 `tasks`
  增加 `user_id`，为 `idempotency_records` 增加 `user_id`。
- 历史任务统一归属到不可登录的 `legacy-owner@taskflow.internal`
  （`password_hash='!locked'`），然后才把 `user_id` 收紧为 NOT NULL。
  新账号看不到任何历史任务。
- 幂等唯一键从 `idempotency_key` 改为 `(user_id, idempotency_key)`。
- 全新 MySQL 数据卷会按文件名顺序自动执行；已有数据卷执行一次：

```bash
./scripts/apply_v3_migration.sh taskflow-stack-mysql-1
```

### Session 与 Cookie

- 登录成功生成 256-bit 随机 Session ID，存 Redis `taskflow:session:<id>`，
  TTL 由 `TASKFLOW_SESSION_TTL` 控制（默认 168h）。
- Cookie 使用 `HttpOnly`、`SameSite=Lax`、`Path=/`；生产 HTTPS 必须设置
  `TASKFLOW_COOKIE_SECURE=true`。
- 写请求额外校验 `Origin`（`TASKFLOW_ALLOWED_ORIGINS`）；无 Origin 的
  命令行请求不受影响。
- Redis 只保存 Session/限流计数，任务状态仍以 MySQL 为准。

### 认证接口

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/auth/register` | 注册并建立 Session（Argon2id，邮箱唯一） |
| POST | `/auth/login` | 登录；未知邮箱与错误密码返回同一错误 |
| POST | `/auth/logout` | 删除服务端 Session 并清除 Cookie |
| GET | `/auth/me` | 返回当前用户（需认证） |

`/tasks`、`/tasks/:id`、`/tasks/:id/execution`、`/tasks/:id/report`、
`/system/summary`、`/system/metrics` 全部要求认证。任务查询在 SQL 层按
`user_id` 过滤，跨用户访问统一返回 404。

### 限流

Redis Lua 固定窗口（按自然分钟重置，边界处整窗重置）：

- 普通任务：`TASKFLOW_RATE_LIMIT_TASKS_PER_MINUTE`（默认 30）。
- Deep Research：`TASKFLOW_RATE_LIMIT_DEEP_RESEARCH_PER_MINUTE`（默认 5）。
- 登录/注册：按 IP 与邮箱分别限流，默认 20/10 次每分钟。
- 超出限制返回 `429` + `Retry-After`。
- 幂等重放先于限流检查：重复提交已成功的 `Idempotency-Key` 不消耗新配额。
- Redis 不可用时：Deep Research 创建返回 503；普通任务放行（成本有界）；
  Session 校验失败返回 503，已有任务继续由 MySQL/RabbitMQ 执行。

### 前端

`/login`、`/register` 采用与 Dashboard 相同的字体与色板。`AuthProvider`
启动时调用 `/auth/me`，未登录跳转登录页；所有请求自动携带同源 Cookie；
401 或 Session 过期时清理前端状态；429 显示 `Retry-After` 提示；侧栏展示
当前邮箱与退出入口。任务列表、执行详情和报告只展示当前用户数据。

## Web Dashboard（React + TypeScript + Vite）

`frontend/` 是 TaskFlow 的研究控制台：创建 Deep Research 任务、查看任务状态与耗时、
查看 execution_id / Worker / Node / Attempt、阅读 Markdown 报告，以及查看任务指标和
系统状态。前端不生成或伪造数据，全部来自真实 API / Prometheus。

```bash
cd frontend
npm install
npm run dev      # http://127.0.0.1:5173
```

Vite 将 `/api` 代理到 `http://127.0.0.1:8081`（Compose 的 api 服务）。生产构建：

```bash
npm run typecheck
npm run build
```

Dashboard 使用的后端补充接口：

| 接口 | 用途 |
|---|---|
| `GET /tasks/:id/execution` | task + `remote_executions` 绑定（execution_id、node、remote status、产物） |
| `GET /tasks/:id/report` | 从共享报告卷读取 Markdown（路径校验、8MB 上限） |
| `GET /system/summary` | 任务/远程执行计数、节点摘要、running lease owners |
| `GET /system/metrics` | 代理 Prometheus：targets、active、1h 完成/失败/重试/Recovery、HTTP rate |

API 容器需要挂载报告卷 `deep-research-reports:/reports:ro`，并配置
`TASKFLOW_REPORT_DIR=/reports`、`TASKFLOW_PROMETHEUS_URL=http://prometheus:9090`
（compose 已配置）。

UI 与验证截图：`bench-results/frontend/`。

## 性能基准（第一轮）

完整报告与原始数据保存在本地的
`bench-results/20261208-155121/`（含 `REPORT.md`、`results.csv`、逐任务 CSV、
Prometheus 快照和资源采样）。`bench-results/` 已被 Git 忽略，不上传 GitHub。

工具：

- `scripts/benchmark/main.go`：Go 压测客户端，唯一 Idempotency-Key、
  受控提交速率、直连 MySQL 跟踪终态、读取 Prometheus 直方图。
- `scripts/benchmark/run_matrix.py`：调整 Worker 副本、warmup、收敛等待、
  资源采样、生成汇总。
- `scripts/benchmark/sql/transitions.sql`：仅用于压测的状态变更观测表与触发器，
  **不修改 TaskFlow 调度逻辑**；压测后已删除触发器。

复现（Apple Silicon / 当前 Compose 网络）：

```bash
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 \
  go build -trimpath -o bench-results/bin/benchmark-linux-arm64 ./scripts/benchmark
python3 scripts/benchmark/run_matrix.py --phase all
```

注意：压测期间需停止宿主 Worker/Scheduler，避免与本项目 Compose 任务竞争；
不要为压测执行 `docker compose down -v`；实验会重建 app 镜像与容器，
但不会删除 MySQL / RabbitMQ 数据卷。
