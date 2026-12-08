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
