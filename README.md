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
