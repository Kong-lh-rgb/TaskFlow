# TaskFlow 性能基准工具（第一轮）

## 组件

| 文件 | 用途 |
|---|---|
| `main.go` | Go 压测客户端：受控速率提交带唯一 Idempotency-Key 的任务；直连 MySQL 跟踪状态变更；从 Prometheus 快照计算 Executor 指标 |
| `run_matrix.py` | 实验编排：调整 Worker 副本、等待 Prometheus target、warmup、收敛 Outbox/队列、采样 Docker/MySQL/RabbitMQ、生成 CSV/报告草稿 |
| `sql/transitions.sql` | 仅用于压测观测的 `bench_task_transitions` 表与两个触发器；不改变任务调度逻辑 |

## 安全边界

- 不执行 `docker compose down -v`，不删除 MySQL / RabbitMQ 数据卷。
- 每组开始前等待任务收敛；实验结束后恢复 Worker 数量。
- 触发器在压测结束后删除，事件表作为原始数据保留。
- 压测客户端以 `--cpus 2 --memory 1g` 的独立容器运行，避免压测机自身无界占用资源。

## 客户端主要参数

```text
-api                 API 地址（容器内 http://api:8081）
-mysql-host/-user/-password/-db
-task-type           prime-count | sleep
-description         100000（prime）或 2（sleep 秒）
-tasks               每组任务数，默认 1000
-rate                目标提交速率 tasks/s；0 表示按并发上限尽快提交
-submit-concurrency  HTTP 提交并发，默认 64
-timeout             等待全部任务终态的最长时间
-out-dir             输出目录（summary.json / tasks.csv / 快照）
-run-id              唯一 run ID（编排器自动加时间戳，避免 Idempotency-Key 复用）
-workers             Worker 数（仅标签，用于报告）
-end-settle          完成后等待 Prometheus 再抓取一次的时间
-skip-metrics        warmup 时跳过 Prometheus 查询
```

## 运行

```bash
# 1. 编译 Linux 二进制（客户端在 Compose 网络内运行）
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 \
  go build -trimpath -o bench-results/bin/benchmark-linux-arm64 ./scripts/benchmark

# 2. 安装观测触发器（编排器会自动检查并安装）
docker compose exec -T mysql sh -c \
  'mysql -uroot -p"$MYSQL_ROOT_PASSWORD" "$MYSQL_DATABASE"' \
  < scripts/benchmark/sql/transitions.sql

# 3. 全量实验（需先确保宿主 TaskFlow 进程已停止）
python3 scripts/benchmark/run_matrix.py --phase all

# 也可只跑某个阶段或某组
python3 scripts/benchmark/run_matrix.py --phase ramp
python3 scripts/benchmark/run_matrix.py --phase matrix --only 'prime'
```

## 输出

`bench-results/<timestamp>/`：

- `results.csv`、`final_metrics.json`、`REPORT.md`
- `runs/<run>/summary.json`：参数、延迟分位、Prometheus 增量、资源摘要
- `runs/<run>/tasks.csv`：逐任务创建/开始/完成时间、排队/执行/端到端延迟
- `runs/<run>/prom_start.json`、`prom_end.json`：原始 bucket/counter 快照
- `runs/<run>/resources_samples.json`：Docker/MySQL/RabbitMQ 原始采样

## 已知测量限制

- 资源采样间隔对 10–20s 的短组偏粗；MySQL 查询速率在极短组可能样本不足。
- `sleep` 的 Executor 直方图 bucket 在 2.0–2.5s 较宽，Prometheus 分位插值会偏大；
  报告同时使用 DB 的 `started_at → finished_at` 观测值。
- Docker Desktop 的 CPU 百分比是单核百分比，不是整机 12 核的占比。
