#!/usr/bin/env bash
#
# TaskFlow 分布式 Worker 故障接管（Failover）一键验收。
#
# 流程：
#   1. 拉起 Compose，确保至少 2 个 worker
#   2. 提交 sleep 任务（默认 15s）
#   3. 等待任务被认领：running / attempt=1 / lease_owner=<某容器>
#   4. 观察心跳续租
#   5. docker kill 该 worker（SIGKILL，绕过优雅退出）
#   6. 等待租约过期 + Scheduler Recovery 重置为 pending
#   7. 等待另一个 worker 以 attempt=2 接管并完成
#   8. 断言最终状态、attempt、lease_owner、结果
#
# 说明：本项目的成功状态是 completed（等价于需求中的 succeeded）。
#
# 用法：scripts/verify_failover.sh
# 可选环境变量：API_URL、SLEEP_SECONDS、HEARTBEAT_WAIT、MAX_WAIT

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

API="${API_URL:-http://127.0.0.1:8081}"
SLEEP_SECONDS="${SLEEP_SECONDS:-15}"
HEARTBEAT_WAIT="${HEARTBEAT_WAIT:-6}"
MAX_WAIT="${MAX_WAIT:-120}"

log() {
    printf '[%s] %s\n' "$(date '+%H:%M:%S')" "$*"
}

fail() {
    log "FAIL: $*"
    exit 1
}

# 在 MySQL 容器内执行 SQL（使用容器自带的环境变量）。
db_sql() {
    docker compose exec -T mysql sh -c \
        'mysql -u"$MYSQL_USER" -p"$MYSQL_PASSWORD" "$MYSQL_DATABASE" -N -B -e "$0"' \
        "$1" 2>/dev/null
}

worker_count() {
    docker compose ps -q worker | wc -l | tr -d ' '
}

# ------------------------------------------------------------
# 1. 环境
# ------------------------------------------------------------
log "拉起 Compose 环境（至少 2 个 worker）"
docker compose up -d --scale worker=2 >/dev/null

for _ in $(seq 1 90); do
    ok=1
    [ "$(worker_count)" -ge 2 ] || ok=0
    docker compose exec -T mysql sh -c \
        'mysqladmin ping -u"$MYSQL_USER" -p"$MYSQL_PASSWORD" --silent' \
        >/dev/null 2>&1 || ok=0
    curl -sf "$API/tasks" >/dev/null 2>&1 || ok=0
    [ "$ok" = 1 ] && break
    sleep 1
done

[ "$(worker_count)" -ge 2 ] || fail "worker 数量不足 2"
curl -sf "$API/tasks" >/dev/null || fail "API $API 不可用"

# 已有数据卷不会自动执行新迁移，这里幂等补一次。
LEASE_COLUMN=$(db_sql "SHOW COLUMNS FROM tasks LIKE 'lease_owner'")
if [ -z "$LEASE_COLUMN" ]; then
    docker compose exec -T mysql sh -c \
        'mysql -u"$MYSQL_USER" -p"$MYSQL_PASSWORD" "$MYSQL_DATABASE"' \
        < migrations/004_add_lease_owner.sql 2>/dev/null
    log "已补充 lease_owner 列"
fi

log "worker 容器: $(docker compose ps --format '{{.Name}}' worker | tr '\n' ' ')"

# ------------------------------------------------------------
# 2. 提交长任务
# ------------------------------------------------------------
KEY="failover-$(date +%s)-$$"
BODY="{\"name\":\"sleep\",\"description\":\"$SLEEP_SECONDS\"}"

RESP=$(curl -s -X POST "$API/tasks" \
    -H 'Content-Type: application/json' \
    -H "Idempotency-Key: $KEY" \
    -d "$BODY")

TASK_ID=$(printf '%s' "$RESP" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
[ -n "$TASK_ID" ] || fail "创建任务失败: $RESP"

log "已创建任务 task_id=$TASK_ID key=$KEY payload='$BODY'"

# ------------------------------------------------------------
# 3. 等待认领（running / attempt=1 / lease_owner）
# ------------------------------------------------------------
OWNER=""
for _ in $(seq 1 60); do
    ROW=$(db_sql "SELECT CONCAT_WS('|',status,attempt,IFNULL(lease_owner,''),IFNULL(lease_expires_at,'')) FROM tasks WHERE id=$TASK_ID")
    STATUS=$(printf '%s' "$ROW" | cut -d'|' -f1)
    ATTEMPT=$(printf '%s' "$ROW" | cut -d'|' -f2)
    OWNER=$(printf '%s' "$ROW" | cut -d'|' -f3)
    LEASE=$(printf '%s' "$ROW" | cut -d'|' -f4)

    if [ "$STATUS" = "running" ] && [ "$ATTEMPT" = "1" ] && [ -n "$OWNER" ]; then
        break
    fi
    sleep 0.5
done

[ "$STATUS" = "running" ] || fail "任务未被认领（当前 status=$STATUS）"
[ "$ATTEMPT" = "1" ] || fail "期望 attempt=1，实际 $ATTEMPT"
[ -n "$OWNER" ] || fail "lease_owner 为空"

log "阶段一 Worker A 认领: status=$STATUS attempt=$ATTEMPT lease_owner=$OWNER lease_expires_at=$LEASE"

# ------------------------------------------------------------
# 4. 心跳续租
# ------------------------------------------------------------
LEASE_BEFORE=$(db_sql "SELECT lease_expires_at FROM tasks WHERE id=$TASK_ID")
sleep "$HEARTBEAT_WAIT"
LEASE_AFTER=$(db_sql "SELECT lease_expires_at FROM tasks WHERE id=$TASK_ID")
log "心跳检查: lease_before=$LEASE_BEFORE lease_after=$LEASE_AFTER"
[ "$LEASE_BEFORE" != "$LEASE_AFTER" ] || log "WARN: 租约未推进（检查心跳）"

# 通过 lease_owner 里的 hostname 找到 Worker A 容器
TARGET=""
for cid in $(docker compose ps -q worker); do
    HOST=$(docker inspect -f '{{.Config.Hostname}}' "$cid")
    case "$OWNER" in
        "$HOST"-*) TARGET="$cid"; break ;;
    esac
done

[ -n "$TARGET" ] || fail "无法从 lease_owner=$OWNER 定位 Worker A 容器"
TARGET_NAME=$(docker inspect -f '{{.Name}}' "$TARGET")
log "Worker A 容器: $TARGET_NAME ($TARGET)"

# ------------------------------------------------------------
# 5. 强杀 Worker A（SIGKILL，不触发优雅退出）
# ------------------------------------------------------------
STATUS_NOW=$(db_sql "SELECT status FROM tasks WHERE id=$TASK_ID")
[ "$STATUS_NOW" = "running" ] || fail "强杀前任务已不在 running（当前 $STATUS_NOW）"

docker update --restart=no "$TARGET" >/dev/null
docker kill "$TARGET" >/dev/null
KILL_AT=$(date +%s)

log "阶段二 docker kill $TARGET_NAME"
log "Worker A 状态: $(docker inspect -f '{{.State.Status}} exit={{.State.ExitCode}}' "$TARGET")"

# ------------------------------------------------------------
# 6. 观察状态流转，等待 Worker B 接管完成
# ------------------------------------------------------------
LAST=""
FINAL_ROW=""

while :; do
    ROW=$(db_sql "SELECT CONCAT_WS('|',status,attempt,IFNULL(lease_owner,''),IFNULL(lease_expires_at,''),IFNULL(next_run_at,''),IFNULL(result,'')) FROM tasks WHERE id=$TASK_ID")

    if [ "$ROW" != "$LAST" ]; then
        log "task#$TASK_ID -> $ROW"
        LAST="$ROW"
    fi

    STATUS=$(printf '%s' "$ROW" | cut -d'|' -f1)

    if [ "$STATUS" = "completed" ] || [ "$STATUS" = "failed" ]; then
        FINAL_ROW="$ROW"
        break
    fi

    if [ $(( $(date +%s) - KILL_AT )) -ge "$MAX_WAIT" ]; then
        fail "等待接管完成超时（$MAX_WAIT 秒），当前: $ROW"
    fi

    sleep 0.5
done

# ------------------------------------------------------------
# 7. 断言
# ------------------------------------------------------------
FINAL_STATUS=$(printf '%s' "$FINAL_ROW" | cut -d'|' -f1)
FINAL_ATTEMPT=$(printf '%s' "$FINAL_ROW" | cut -d'|' -f2)
FINAL_OWNER=$(printf '%s' "$FINAL_ROW" | cut -d'|' -f3)
FINAL_RESULT=$(printf '%s' "$FINAL_ROW" | cut -d'|' -f6)

[ "$FINAL_STATUS" = "completed" ] || fail "最终状态应为 completed（succeeded），实际 $FINAL_STATUS"
[ "$FINAL_ATTEMPT" = "2" ] || fail "最终 attempt 应为 2，实际 $FINAL_ATTEMPT"
[ -z "$FINAL_OWNER" ] || fail "完成后 lease_owner 应清空，实际 $FINAL_OWNER"
[ "$FINAL_RESULT" = "slept ${SLEEP_SECONDS}s" ] || \
    fail "结果应为 'slept ${SLEEP_SECONDS}s'，实际 '$FINAL_RESULT'"

# Worker B 必须存在且认领过 attempt=2。
# 注意：不能用 `docker logs | grep -q`——
# pipefail 下 grep 提前退出会让 docker logs 收到 SIGPIPE(141)。
B_CID=""
B_NAME=""
for cid in $(docker compose ps -q worker); do
    WORKER_LOGS=$(docker logs "$cid" 2>&1 || true)
    case "$WORKER_LOGS" in
        *"claimed task=$TASK_ID attempt=2"*)
            B_CID="$cid"
            B_NAME=$(docker inspect -f '{{.Name}}' "$cid")
            break
            ;;
    esac
done

[ -n "$B_CID" ] || fail "未找到以 attempt=2 接管任务的 Worker B 日志"

log "阶段四 Worker B 接管: $B_NAME"

# ------------------------------------------------------------
# 8. 证据输出
# ------------------------------------------------------------
echo
echo "================ 最终数据库状态 ================"
db_sql "SELECT id,name,status,attempt,IFNULL(lease_owner,'NULL'),IFNULL(lease_expires_at,'NULL'),IFNULL(result,'NULL') FROM tasks WHERE id=$TASK_ID"

echo
echo "================ Scheduler Recovery 日志 ================"
docker compose logs --no-log-prefix scheduler 2>/dev/null | grep -E 'Recovery' | tail -5

echo
echo "================ Worker A (已强杀) 日志 ================"
docker logs "$TARGET" 2>&1 | \
    grep -E "claimed task=$TASK_ID|heartbeat: task=$TASK_ID|completed task=$TASK_ID" | \
    tail -8

echo
echo "================ Worker B (接管) 日志 ================"
docker logs "$B_CID" 2>&1 | \
    grep -E "claimed task=$TASK_ID|completed task=$TASK_ID|not runnable, ack|heartbeat: task=$TASK_ID" | \
    tail -8

echo
log "PASS: Worker A 强杀后，Worker B 以 attempt=2 接管并完成；结果只落库一次"
log "提示：恢复两副本可执行 docker compose up -d --scale worker=2"
