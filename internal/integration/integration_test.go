package integration

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/joho/godotenv"
	amqp "github.com/rabbitmq/amqp091-go"

	"taskflow/internal/lifecycle"
	"taskflow/internal/mq"
	"taskflow/internal/store"
	"taskflow/internal/task"
)

const (
	primeLimit      = 100000
	primeCountValue = "9592" // π(100000)
	taskWaitTimeout = 15 * time.Second
)

// loadDotEnv 依次尝试当前目录和仓库根目录的 .env。
// go test 的工作目录是包目录，仓库根目录在两级之上。
func loadDotEnv() {
	for _, path := range []string{".env", "../../.env"} {
		if err := godotenv.Load(path); err == nil {
			return
		}
	}
}

type testEnv struct {
	store *store.Store
	db    *sql.DB
	url   string
}

// newTestEnv 加载 .env，并检查 MySQL / RabbitMQ 是否可用。
// 任一依赖不可用时跳过集成测试并说明原因。
func newTestEnv(t *testing.T) *testEnv {
	t.Helper()

	loadDotEnv()

	dsn := os.Getenv("TASKFLOW_DSN")
	if dsn == "" {
		t.Skip("TASKFLOW_DSN 未设置，跳过集成测试")
	}

	st, err := store.Open(dsn)
	if err != nil {
		t.Skipf("MySQL 不可用: %v", err)
	}
	t.Cleanup(func() { st.Close() })

	// 测试夹具/断言直接使用原始连接，避免扩大 Store 的公开 API。
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Skipf("打开 MySQL 失败: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	ctx, cancel := context.WithTimeout(
		context.Background(), 3*time.Second,
	)
	defer cancel()

	if err := db.PingContext(ctx); err != nil {
		t.Skipf("MySQL 不可用: %v", err)
	}

	url := os.Getenv("TASKFLOW_AMQP_URL")
	if url == "" {
		t.Skip("TASKFLOW_AMQP_URL 未设置，跳过集成测试")
	}

	conn, err := mq.Connect(url)
	if err != nil {
		t.Skipf("RabbitMQ 不可用: %v", err)
	}
	conn.Close()

	return &testEnv{store: st, db: db, url: url}
}

// createTaskFixture 创建测试任务，并在测试结束后清理。
func createTaskFixture(
	t *testing.T,
	env *testEnv,
	name string,
	description string,
) int64 {
	t.Helper()

	result, err := env.db.Exec(`
		INSERT INTO tasks (name, description, status)
		VALUES (?, ?, 'pending')
	`, name, description)
	if err != nil {
		t.Fatalf("创建测试任务失败: %v", err)
	}

	taskID, err := result.LastInsertId()
	if err != nil {
		t.Fatalf("获取测试任务 ID 失败: %v", err)
	}

	t.Cleanup(func() {
		_, _ = env.db.Exec(
			"DELETE FROM outbox_events WHERE task_id = ?", taskID,
		)
		_, _ = env.db.Exec("DELETE FROM tasks WHERE id = ?", taskID)
	})

	return taskID
}

// waitTaskStatus 轮询等待任务达到指定状态。
func waitTaskStatus(
	t *testing.T,
	env *testEnv,
	taskID int64,
	status string,
) (attempt int, result sql.NullString) {
	t.Helper()

	deadline := time.Now().Add(taskWaitTimeout)

	for time.Now().Before(deadline) {
		var currentStatus string

		err := env.db.QueryRow(`
			SELECT status, attempt, result
			FROM tasks
			WHERE id = ?
		`, taskID).Scan(&currentStatus, &attempt, &result)
		if err != nil {
			t.Fatalf("查询任务状态失败: %v", err)
		}

		if currentStatus == status {
			return attempt, result
		}

		time.Sleep(50 * time.Millisecond)
	}

	t.Fatalf(
		"等待任务 %d 状态 %q 超时（当前 attempt=%d）",
		taskID, status, attempt,
	)
	return 0, sql.NullString{}
}

// startTestConsumers 启动真实 Consumer，并返回退出函数。
func startTestConsumers(
	t *testing.T,
	env *testEnv,
) func() {
	t.Helper()

	svc := task.NewService(env.store)

	ctx, cancel := context.WithCancel(context.Background())
	stop := make(chan struct{})
	var wg sync.WaitGroup

	mq.StartConsumers(ctx, stop, env.url, svc, &wg)

	var once sync.Once

	return func() {
		once.Do(func() {
			close(stop)

			done := make(chan struct{})

			go func() {
				wg.Wait()
				close(done)
			}()

			select {
			case <-done:
			case <-time.After(10 * time.Second):
				cancel()
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Log("Consumer 优雅退出超时")
				}
			}

			cancel()
		})
	}
}

// 按 task_id 认领并执行任务，结果正确落库；
// 重复通知不会再次执行。
func TestProcessTaskByIDIsIdempotent(t *testing.T) {
	env := newTestEnv(t)
	svc := task.NewService(env.store)

	taskID := createTaskFixture(
		t, env, "prime-count", fmt.Sprint(primeLimit),
	)

	outcome, err := svc.ProcessByID(
		context.Background(), 1, taskID,
	)
	if err != nil {
		t.Fatalf("执行任务失败: %v", err)
	}
	if outcome != task.OutcomeCompleted {
		t.Fatalf("期望 completed，实际 outcome=%d", outcome)
	}

	attempt, result := waitTaskStatus(t, env, taskID, "completed")
	if attempt != 1 {
		t.Fatalf("期望 attempt=1，实际 %d", attempt)
	}
	if !result.Valid || result.String != primeCountValue {
		t.Fatalf(
			"期望结果 %s，实际 %v",
			primeCountValue, result.String,
		)
	}

	// 重复消息：任务已完成，不可再次认领
	outcome, err = svc.ProcessByID(
		context.Background(), 2, taskID,
	)
	if err != nil {
		t.Fatalf("重复处理返回错误: %v", err)
	}
	if outcome != task.OutcomeNotRunnable {
		t.Fatalf(
			"期望 not runnable，实际 outcome=%d", outcome,
		)
	}

	attempt, _ = waitTaskStatus(t, env, taskID, "completed")
	if attempt != 1 {
		t.Fatalf("重复消息导致重复执行，attempt=%d", attempt)
	}
}

// Outbox 事件发布 → Consumer 接收 → 认领执行 → ACK。
func TestOutboxToConsumerEndToEnd(t *testing.T) {
	env := newTestEnv(t)

	shutdown := startTestConsumers(t, env)
	defer shutdown()

	// 走 HTTP 层同一条路径：任务与 Outbox 事件同事务创建
	created, err := env.store.CreateTask(
		context.Background(), "prime-count", fmt.Sprint(primeLimit),
	)
	if err != nil {
		t.Fatalf("创建任务失败: %v", err)
	}

	taskID := created.ID

	t.Cleanup(func() {
		_, _ = env.db.Exec(
			"DELETE FROM outbox_events WHERE task_id = ?", taskID,
		)
		_, _ = env.db.Exec("DELETE FROM tasks WHERE id = ?", taskID)
	})

	ctx, cancel := context.WithTimeout(
		context.Background(), 5*time.Second,
	)
	defer cancel()

	if err := lifecycle.PublishPendingEvents(
		ctx, env.store, env.url,
	); err != nil {
		t.Fatalf("Outbox 发布失败: %v", err)
	}

	var publishedAt sql.NullTime

	err = env.db.QueryRow(`
		SELECT published_at FROM outbox_events WHERE task_id = ?
	`, taskID).Scan(&publishedAt)
	if err != nil {
		t.Fatalf("查询 Outbox 事件失败: %v", err)
	}
	if !publishedAt.Valid {
		t.Fatal("Outbox 事件未被标记为已发布")
	}

	attempt, result := waitTaskStatus(t, env, taskID, "completed")
	if attempt != 1 {
		t.Fatalf("期望 attempt=1，实际 %d", attempt)
	}
	if !result.Valid || result.String != primeCountValue {
		t.Fatalf(
			"期望结果 %s，实际 %v",
			primeCountValue, result.String,
		)
	}
}

// Consumer 在 ACK 前断开时，消息应重新投递并被真正执行。
func TestRedeliveryWhenNotAcked(t *testing.T) {
	env := newTestEnv(t)

	taskID := createTaskFixture(
		t, env, "prime-count", fmt.Sprint(primeLimit),
	)

	// 1. 消费队列，拿到本任务通知但不 ACK
	conn, err := mq.Connect(env.url)
	if err != nil {
		t.Fatalf("连接 RabbitMQ 失败: %v", err)
	}

	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("打开 Channel 失败: %v", err)
	}

	deliveries, err := ch.Consume(
		mq.TaskQueue, "", false, false, false, false, nil,
	)
	if err != nil {
		t.Fatalf("订阅队列失败: %v", err)
	}

	if err := publishTaskByID(
		context.Background(), env.url, taskID,
	); err != nil {
		t.Fatalf("发布测试消息失败: %v", err)
	}

	waitForTaskMessage(t, deliveries, taskID)

	// 模拟 Consumer 崩溃：Channel 关闭，未 ACK 的消息重新入队
	if err := ch.Close(); err != nil {
		t.Fatalf("关闭 Channel 失败: %v", err)
	}
	conn.Close()

	// 2. 验证消息确实被重新投递（Redelivered=true）
	conn2, err := mq.Connect(env.url)
	if err != nil {
		t.Fatalf("重新连接 RabbitMQ 失败: %v", err)
	}

	ch2, err := conn2.Channel()
	if err != nil {
		t.Fatalf("打开 Channel 失败: %v", err)
	}

	deliveries2, err := ch2.Consume(
		mq.TaskQueue, "", false, false, false, false, nil,
	)
	if err != nil {
		t.Fatalf("订阅队列失败: %v", err)
	}

	delivery := waitForTaskMessage(t, deliveries2, taskID)

	if !delivery.Redelivered {
		t.Fatal("期望消息被重新投递（Redelivered=true）")
	}

	// 放回队列，交给真实 Consumer 处理
	if err := delivery.Nack(false, true); err != nil {
		t.Fatalf("重新入队失败: %v", err)
	}

	ch2.Close()
	conn2.Close()

	// 3. 真实 Consumer 应消费重投消息并完成任务
	shutdown := startTestConsumers(t, env)
	defer shutdown()

	attempt, result := waitTaskStatus(t, env, taskID, "completed")
	if attempt != 1 {
		t.Fatalf("期望 attempt=1，实际 %d", attempt)
	}
	if !result.Valid || result.String != primeCountValue {
		t.Fatalf(
			"期望结果 %s，实际 %v",
			primeCountValue, result.String,
		)
	}
}

// Consumer 与 MySQL 轮询并发认领同一任务，只执行一次。
func TestConcurrentClaimNoDuplicate(t *testing.T) {
	env := newTestEnv(t)
	svc := task.NewService(env.store)

	taskID := createTaskFixture(
		t, env, "prime-count", fmt.Sprint(primeLimit),
	)

	var wg sync.WaitGroup
	outcomes := make(chan task.Outcome, 11)

	// 10 个 MySQL 轮询 Worker
	for i := 1; i <= 10; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			_ = svc.ProcessNext(context.Background(), id)
		}(i)
	}

	// 1 个 Consumer 按 ID 认领
	wg.Add(1)
	go func() {
		defer wg.Done()
		outcome, err := svc.ProcessByID(
			context.Background(), 100, taskID,
		)
		if err != nil {
			outcomes <- task.OutcomeUnknown
			return
		}
		outcomes <- outcome
	}()

	wg.Wait()
	close(outcomes)

	completed := 0
	for outcome := range outcomes {
		if outcome == task.OutcomeCompleted {
			completed++
		}
	}

	// 按 ID 的 Consumer 可能先认领（completed），
	// 也可能被轮询 Worker 抢先（not runnable）。
	if completed > 1 {
		t.Fatalf("任务被重复执行，completed=%d", completed)
	}

	attempt, result := waitTaskStatus(t, env, taskID, "completed")
	if attempt != 1 {
		t.Fatalf("期望 attempt=1，实际 %d", attempt)
	}
	if !result.Valid || result.String != primeCountValue {
		t.Fatalf(
			"期望结果 %s，实际 %v",
			primeCountValue, result.String,
		)
	}
}

// waitForTaskMessage 等待指定 task_id 的消息，
// 丢弃并 ACK 队列中历史遗留的通知。
func waitForTaskMessage(
	t *testing.T,
	deliveries <-chan amqp.Delivery,
	taskID int64,
) amqp.Delivery {
	t.Helper()

	timeout := time.After(10 * time.Second)

	for {
		select {
		case delivery, ok := <-deliveries:
			if !ok {
				t.Fatal("消息通道已关闭")
			}

			var msg task.Message
			if err := json.Unmarshal(
				delivery.Body, &msg,
			); err != nil {
				t.Fatalf("消息格式非法: %v", err)
			}

			if msg.TaskID == taskID {
				return delivery
			}

			// 历史遗留通知对应的任务已完成，ACK 清理
			if err := delivery.Ack(false); err != nil {
				t.Fatalf("清理历史消息失败: %v", err)
			}

		case <-timeout:
			t.Fatalf("等待 task_id=%d 的消息超时", taskID)
		}
	}
}

// publishTaskByID 直接向队列发布一条任务通知。
func publishTaskByID(
	ctx context.Context,
	url string,
	taskID int64,
) error {
	conn, err := mq.Connect(url)
	if err != nil {
		return err
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()

	if err := mq.DeclareTaskQueue(ch); err != nil {
		return err
	}

	return mq.Publish(ctx, ch, taskID)
}
