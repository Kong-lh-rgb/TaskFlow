package integration

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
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
	store  *store.Store
	db     *sql.DB
	url    string
	userID int64
}

// ensureTestUser creates one stable ownership row for fixtures. It is not a
// login account (invalid Argon2 hash); HTTP tests open sessions directly.
func ensureTestUser(t *testing.T, db *sql.DB) int64 {
	t.Helper()

	const email = "itest-owner@taskflow.invalid"
	if _, err := db.Exec(`
		INSERT INTO users (email, password_hash)
		VALUES (?, '!locked')
		ON DUPLICATE KEY UPDATE id = LAST_INSERT_ID(id)
	`, email); err != nil {
		t.Fatalf("创建测试用户失败: %v", err)
	}

	var id int64
	if err := db.QueryRow(
		"SELECT id FROM users WHERE email = ?", email,
	).Scan(&id); err != nil {
		t.Fatalf("查询测试用户失败: %v", err)
	}

	return id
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

	return &testEnv{
		store:  st,
		db:     db,
		url:    url,
		userID: ensureTestUser(t, db),
	}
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
		INSERT INTO tasks (user_id, name, description, status)
		VALUES (?, ?, ?, 'pending')
	`, env.userID, name, description)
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

	return startConsumersWith(
		t, env, task.NewService(env.store),
	)
}

// startConsumersWith 使用给定的 Service 启动真实 Consumer。
// 允许测试注入不可用的数据层等故障。
func startConsumersWith(
	t *testing.T,
	env *testEnv,
	svc *task.Service,
) func() {
	t.Helper()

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
		context.Background(), env.userID,
		"prime-count", fmt.Sprint(primeLimit),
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
			_, _ = svc.ProcessNext(context.Background(), id)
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

// ==============================
// HTTP 创建任务幂等性
// ==============================

var testHTTPClient = &http.Client{Timeout: 20 * time.Second}

type taskPostResult struct {
	status int
	task   task.Task
	body   string
	err    error
}

// doPostTask 发送 POST /tasks，可在 goroutine 中安全调用。
func doPostTask(
	srv *httptest.Server,
	key string,
	body string,
) taskPostResult {
	req, err := http.NewRequest(
		http.MethodPost,
		srv.URL+"/tasks",
		strings.NewReader(body),
	)
	if err != nil {
		return taskPostResult{err: err}
	}

	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	if value, ok := testServerCookies.Load(srv.URL); ok {
		req.Header.Set("Cookie", value.(string))
	}

	resp, err := testHTTPClient.Do(req)
	if err != nil {
		return taskPostResult{err: err}
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return taskPostResult{err: err}
	}

	result := taskPostResult{
		status: resp.StatusCode,
		body:   string(data),
	}

	if resp.StatusCode == http.StatusOK ||
		resp.StatusCode == http.StatusCreated {
		if err := json.Unmarshal(data, &result.task); err != nil {
			result.err = err
		}
	}

	return result
}

// postTask 在测试主 goroutine 中使用，失败直接终止测试。
func postTask(
	t *testing.T,
	srv *httptest.Server,
	key string,
	body string,
) (int, task.Task) {
	t.Helper()

	result := doPostTask(srv, key, body)
	if result.err != nil {
		t.Fatalf("POST /tasks 失败: %v", result.err)
	}

	return result.status, result.task
}

func uniqueName(t *testing.T) string {
	t.Helper()
	return fmt.Sprintf(
		"itest-%s-%d",
		t.Name(),
		time.Now().UnixNano(),
	)
}

func uniqueKey(t *testing.T) string {
	t.Helper()
	return fmt.Sprintf(
		"itest-key-%d",
		time.Now().UnixNano(),
	)
}

func countRows(
	t *testing.T,
	db *sql.DB,
	query string,
	args ...any,
) int {
	t.Helper()

	var n int
	if err := db.QueryRow(query, args...).Scan(&n); err != nil {
		t.Fatalf("查询失败 (%s): %v", query, err)
	}
	return n
}

// cleanupTasksByName 只清理测试自己创建的任务及相关记录。
// 名称使用唯一前缀，不会触碰用户数据。
func cleanupTasksByName(
	t *testing.T,
	env *testEnv,
	name string,
) {
	t.Cleanup(func() {
		_, _ = env.db.Exec(`
			DELETE ir FROM idempotency_records ir
			JOIN tasks t ON t.id = ir.task_id
			WHERE t.name = ?
		`, name)
		_, _ = env.db.Exec(`
			DELETE o FROM outbox_events o
			JOIN tasks t ON t.id = o.task_id
			WHERE t.name = ?
		`, name)
		_, _ = env.db.Exec(
			"DELETE FROM tasks WHERE name = ?", name,
		)
	})
}

func cleanupTaskByID(
	t *testing.T,
	env *testEnv,
	taskID int64,
) {
	t.Cleanup(func() {
		_, _ = env.db.Exec(
			"DELETE FROM idempotency_records WHERE task_id = ?",
			taskID,
		)
		_, _ = env.db.Exec(
			"DELETE FROM outbox_events WHERE task_id = ?",
			taskID,
		)
		_, _ = env.db.Exec(
			"DELETE FROM tasks WHERE id = ?", taskID,
		)
	})
}

func createBody(name, description string) string {
	return fmt.Sprintf(
		`{"name":%q,"description":%q}`,
		name, description,
	)
}

// 相同 Key、相同参数重复提交：201 → 200，同一个 task_id。
// 第二次使用字段顺序不同的 JSON，验证指纹与字段顺序无关。
func TestIdempotencySameKeySameParams(t *testing.T) {
	env := newTestEnv(t)
	srv := newTestServer(t, env)

	key := uniqueKey(t)
	name := uniqueName(t)
	cleanupTasksByName(t, env, name)

	status1, first := postTask(
		t, srv, key, createBody(name, "1000"),
	)
	if status1 != http.StatusCreated {
		t.Fatalf("首次提交期望 201，实际 %d", status1)
	}

	// 字段顺序不同，规范化后指纹相同
	reordered := fmt.Sprintf(
		`{"description":%q,"name":%q}`,
		"1000", name,
	)
	status2, second := postTask(t, srv, key, reordered)
	if status2 != http.StatusOK {
		t.Fatalf("重复提交期望 200，实际 %d", status2)
	}
	if first.ID == 0 || second.ID != first.ID {
		t.Fatalf(
			"期望返回同一个 task_id，首次=%d 重复=%d",
			first.ID, second.ID,
		)
	}

	if n := countRows(t, env.db,
		"SELECT COUNT(*) FROM tasks WHERE name = ?", name,
	); n != 1 {
		t.Fatalf("期望 1 条任务，实际 %d", n)
	}
	if n := countRows(t, env.db,
		"SELECT COUNT(*) FROM outbox_events WHERE task_id = ?",
		first.ID,
	); n != 1 {
		t.Fatalf("期望 1 条 Outbox 事件，实际 %d", n)
	}
	if n := countRows(t, env.db,
		"SELECT COUNT(*) FROM idempotency_records WHERE idempotency_key = ?",
		key,
	); n != 1 {
		t.Fatalf("期望 1 条幂等记录，实际 %d", n)
	}
}

// 相同 Key、不同参数：返回 422，且不创建新任务。
func TestIdempotencySameKeyDifferentParams(t *testing.T) {
	env := newTestEnv(t)
	srv := newTestServer(t, env)

	key := uniqueKey(t)
	name := uniqueName(t)
	cleanupTasksByName(t, env, name)

	status1, first := postTask(
		t, srv, key, createBody(name, "1000"),
	)
	if status1 != http.StatusCreated {
		t.Fatalf("首次提交期望 201，实际 %d", status1)
	}

	status2, _ := postTask(
		t, srv, key, createBody(name, "2000"),
	)
	if status2 != http.StatusUnprocessableEntity {
		t.Fatalf("不同参数期望 422，实际 %d", status2)
	}

	if n := countRows(t, env.db,
		"SELECT COUNT(*) FROM tasks WHERE name = ?", name,
	); n != 1 {
		t.Fatalf("期望仍只有 1 条任务，实际 %d", n)
	}
	if n := countRows(t, env.db,
		"SELECT COUNT(*) FROM outbox_events WHERE task_id = ?",
		first.ID,
	); n != 1 {
		t.Fatalf("期望 1 条 Outbox 事件，实际 %d", n)
	}
}

// 不同 Key、相同参数：允许创建多条任务。
func TestIdempotencyDifferentKeySameParams(t *testing.T) {
	env := newTestEnv(t)
	srv := newTestServer(t, env)

	name := uniqueName(t)
	cleanupTasksByName(t, env, name)

	status1, first := postTask(
		t, srv, uniqueKey(t), createBody(name, "1000"),
	)
	status2, second := postTask(
		t, srv, uniqueKey(t), createBody(name, "1000"),
	)

	if status1 != http.StatusCreated ||
		status2 != http.StatusCreated {
		t.Fatalf(
			"期望两次都返回 201，实际 %d / %d",
			status1, status2,
		)
	}
	if first.ID == second.ID {
		t.Fatalf("不同 Key 不应复用 task_id: %d", first.ID)
	}

	if n := countRows(t, env.db,
		"SELECT COUNT(*) FROM tasks WHERE name = ?", name,
	); n != 2 {
		t.Fatalf("期望 2 条任务，实际 %d", n)
	}
}

// 20 个并发请求使用相同 Key：只有一条任务和一条 Outbox 事件。
func TestIdempotencyConcurrentSameKey(t *testing.T) {
	env := newTestEnv(t)
	srv := newTestServer(t, env)

	key := uniqueKey(t)
	name := uniqueName(t)
	cleanupTasksByName(t, env, name)

	body := createBody(name, "1000")

	const concurrency = 20

	results := make(chan taskPostResult, concurrency)
	var wg sync.WaitGroup

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results <- doPostTask(srv, key, body)
		}()
	}

	wg.Wait()
	close(results)

	created := 0
	reused := 0
	var taskID int64

	for result := range results {
		if result.err != nil {
			t.Fatalf("并发 POST 失败: %v", result.err)
		}

		switch result.status {
		case http.StatusCreated:
			created++
		case http.StatusOK:
			reused++
		default:
			t.Fatalf(
				"并发 POST 期望 200/201，实际 %d: %s",
				result.status, result.body,
			)
		}

		if result.task.ID == 0 {
			t.Fatalf("响应缺少 task_id: %s", result.body)
		}
		if taskID == 0 {
			taskID = result.task.ID
		} else if result.task.ID != taskID {
			t.Fatalf(
				"并发请求返回了不同 task_id: %d vs %d",
				taskID, result.task.ID,
			)
		}
	}

	if created != 1 || reused != concurrency-1 {
		t.Fatalf(
			"期望 1 次 201 和 %d 次 200，实际 201=%d 200=%d",
			concurrency-1, created, reused,
		)
	}

	if n := countRows(t, env.db,
		"SELECT COUNT(*) FROM tasks WHERE name = ?", name,
	); n != 1 {
		t.Fatalf("期望 1 条任务，实际 %d", n)
	}
	if n := countRows(t, env.db,
		"SELECT COUNT(*) FROM outbox_events WHERE task_id = ?",
		taskID,
	); n != 1 {
		t.Fatalf("期望 1 条 Outbox 事件，实际 %d", n)
	}
	if n := countRows(t, env.db,
		"SELECT COUNT(*) FROM idempotency_records WHERE idempotency_key = ?",
		key,
	); n != 1 {
		t.Fatalf("期望 1 条幂等记录，实际 %d", n)
	}
}

// 事务中途失败（Key 超长，在写入幂等记录时失败）后，
// 不回留下任务、Outbox 或幂等记录。
func TestIdempotencyRollbackLeavesNoResidue(t *testing.T) {
	env := newTestEnv(t)

	name := uniqueName(t)
	description := "1000"
	longKey := strings.Repeat("k", 200) // 超过 VARCHAR(128)

	_, _, err := env.store.CreateTaskIdempotent(
		context.Background(),
		env.userID,
		longKey,
		task.Fingerprint(name, description),
		name,
		description,
	)
	if err == nil {
		t.Fatal("期望超长 Key 导致事务失败")
	}

	if n := countRows(t, env.db,
		"SELECT COUNT(*) FROM tasks WHERE name = ?", name,
	); n != 0 {
		t.Fatalf("事务回滚后残留任务: %d", n)
	}
	if n := countRows(t, env.db, `
		SELECT COUNT(*) FROM outbox_events o
		JOIN tasks t ON t.id = o.task_id
		WHERE t.name = ?
	`, name); n != 0 {
		t.Fatalf("事务回滚后残留 Outbox 事件: %d", n)
	}
	if n := countRows(t, env.db,
		"SELECT COUNT(*) FROM idempotency_records WHERE idempotency_key = ?",
		longKey,
	); n != 0 {
		t.Fatalf("事务回滚后残留幂等记录: %d", n)
	}
}

// 原任务已完成后重复提交相同 Key/参数，仍返回原 task_id。
func TestIdempotencyAfterTaskCompleted(t *testing.T) {
	env := newTestEnv(t)
	srv := newTestServer(t, env)

	key := uniqueKey(t)
	body := createBody("prime-count", fmt.Sprint(primeLimit))

	status1, first := postTask(t, srv, key, body)
	if status1 != http.StatusCreated {
		t.Fatalf("首次提交期望 201，实际 %d", status1)
	}

	cleanupTaskByID(t, env, first.ID)

	// 直接执行，使任务进入 completed
	svc := task.NewService(env.store)

	outcome, err := svc.ProcessByID(
		context.Background(), 1, first.ID,
	)
	if err != nil {
		t.Fatalf("执行任务失败: %v", err)
	}
	if outcome != task.OutcomeCompleted {
		t.Fatalf("期望 completed，实际 outcome=%d", outcome)
	}

	attempt, result := waitTaskStatus(
		t, env, first.ID, "completed",
	)
	if attempt != 1 {
		t.Fatalf("期望 attempt=1，实际 %d", attempt)
	}
	if !result.Valid || result.String != primeCountValue {
		t.Fatalf(
			"期望结果 %s，实际 %v",
			primeCountValue, result.String,
		)
	}

	status2, second := postTask(t, srv, key, body)
	if status2 != http.StatusOK {
		t.Fatalf("完成后重复提交期望 200，实际 %d", status2)
	}
	if second.ID != first.ID {
		t.Fatalf(
			"期望原 task_id=%d，实际 %d",
			first.ID, second.ID,
		)
	}
	if second.Status != "completed" {
		t.Fatalf("期望返回已完成状态，实际 %q", second.Status)
	}

	if n := countRows(t, env.db,
		"SELECT COUNT(*) FROM outbox_events WHERE task_id = ?",
		first.ID,
	); n != 1 {
		t.Fatalf("期望仍只有 1 条 Outbox 事件，实际 %d", n)
	}
}

// ==============================
// 第二阶段：RabbitMQ 消息幂等与故障恢复
// ==============================

// openManualConsumer 打开一个手动 ACK 的 Consumer。
func openManualConsumer(
	t *testing.T,
	url string,
) (*amqp.Connection, *amqp.Channel, <-chan amqp.Delivery) {
	t.Helper()

	conn, err := mq.Connect(url)
	if err != nil {
		t.Fatalf("连接 RabbitMQ 失败: %v", err)
	}

	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		t.Fatalf("打开 Channel 失败: %v", err)
	}

	deliveries, err := ch.Consume(
		mq.TaskQueue, "", false, false, false, false, nil,
	)
	if err != nil {
		ch.Close()
		conn.Close()
		t.Fatalf("订阅队列失败: %v", err)
	}

	return conn, ch, deliveries
}

// queueReadyCount 通过 passive declare 读取待投递消息数。
func queueReadyCount(t *testing.T, url string) int {
	t.Helper()

	conn, err := mq.Connect(url)
	if err != nil {
		t.Fatalf("连接 RabbitMQ 失败: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("打开 Channel 失败: %v", err)
	}
	defer ch.Close()

	q, err := ch.QueueDeclarePassive(
		mq.TaskQueue, true, false, false, false, nil,
	)
	if err != nil {
		t.Fatalf("读取队列状态失败: %v", err)
	}

	return q.Messages
}

// waitQueueEmpty 等待队列中没有待投递消息。
// 注意 ready=0 也可能表示消息尚未 ACK，
// 因此调用方在停止 Consumer 后还需再检查一次。
func waitQueueEmpty(t *testing.T, url string) {
	t.Helper()

	deadline := time.Now().Add(taskWaitTimeout)

	for time.Now().Before(deadline) {
		if queueReadyCount(t, url) == 0 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}

	t.Fatal("等待队列清空超时")
}

// waitQueueConsumers 等待至少 atLeast 个 Consumer 连接到队列。
func waitQueueConsumers(t *testing.T, url string, atLeast int) {
	t.Helper()

	deadline := time.Now().Add(taskWaitTimeout)

	for time.Now().Before(deadline) {
		conn, err := mq.Connect(url)
		if err == nil {
			ch, chErr := conn.Channel()

			connected := false
			if chErr == nil {
				q, qErr := ch.QueueDeclarePassive(
					mq.TaskQueue, true, false, false, false, nil,
				)
				connected = qErr == nil && q.Consumers >= atLeast
				ch.Close()
			}

			conn.Close()

			if connected {
				return
			}
		}

		time.Sleep(100 * time.Millisecond)
	}

	t.Fatal("等待 Consumer 连接到队列超时")
}

// waitQueueNotEmpty 确认消息仍在队列中（没有被 ACK）。
func waitQueueNotEmpty(t *testing.T, url string) {
	t.Helper()

	deadline := time.Now().Add(taskWaitTimeout)

	for time.Now().Before(deadline) {
		if queueReadyCount(t, url) > 0 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}

	t.Fatal("期望消息未被 ACK，但队列为空")
}

// drainTaskMessage 清理队列中本测试的消息（ACK 丢弃）。
func drainTaskMessage(
	t *testing.T,
	url string,
	taskID int64,
) {
	t.Helper()

	conn, err := mq.Connect(url)
	if err != nil {
		t.Logf("清理消息时连接 RabbitMQ 失败: %v", err)
		return
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		t.Logf("清理消息时打开 Channel 失败: %v", err)
		return
	}
	defer ch.Close()

	deliveries, err := ch.Consume(
		mq.TaskQueue, "", false, false, false, false, nil,
	)
	if err != nil {
		t.Logf("清理消息时订阅队列失败: %v", err)
		return
	}

	timeout := time.After(5 * time.Second)

	for {
		select {
		case delivery, ok := <-deliveries:
			if !ok {
				return
			}

			var msg task.Message
			_ = json.Unmarshal(delivery.Body, &msg)
			_ = delivery.Ack(false)

			if msg.TaskID == taskID {
				return
			}

		case <-timeout:
			return
		}
	}
}

// 两条相同 task_id 的消息：只成功认领一次，attempt 保持 1。
func TestConsumerDuplicateMessagesSingleClaim(t *testing.T) {
	env := newTestEnv(t)

	taskID := createTaskFixture(
		t, env, "prime-count", fmt.Sprint(primeLimit),
	)

	shutdown := startTestConsumers(t, env)
	defer shutdown()

	// 实验 1：两个相同 task_id 的消息并发投递
	for i := 0; i < 2; i++ {
		if err := publishTaskByID(
			context.Background(), env.url, taskID,
		); err != nil {
			t.Fatalf("发布第 %d 条消息失败: %v", i+1, err)
		}
	}

	attempt, result := waitTaskStatus(
		t, env, taskID, "completed",
	)
	if attempt != 1 {
		t.Fatalf(
			"期望只认领一次 attempt=1，实际 %d", attempt,
		)
	}
	if !result.Valid || result.String != primeCountValue {
		t.Fatalf(
			"期望结果 %s，实际 %v",
			primeCountValue, result.String,
		)
	}

	waitQueueEmpty(t, env.url)

	// 停止后再次确认消息已 ACK，没有被重新入队
	shutdown()
	if n := queueReadyCount(t, env.url); n != 0 {
		t.Fatalf("停止后队列仍有未 ACK 消息: %d", n)
	}
}

// 任务已完成后收到重复消息：ACK，不重新执行。
func TestConsumerDuplicateAfterCompleted(t *testing.T) {
	env := newTestEnv(t)

	taskID := createTaskFixture(
		t, env, "prime-count", fmt.Sprint(primeLimit),
	)

	// 实验 2：先把任务直接执行到 completed
	svc := task.NewService(env.store)

	outcome, err := svc.ProcessByID(
		context.Background(), 1, taskID,
	)
	if err != nil {
		t.Fatalf("执行任务失败: %v", err)
	}
	if outcome != task.OutcomeCompleted {
		t.Fatalf("期望 completed，实际 outcome=%d", outcome)
	}

	attempt, _ := waitTaskStatus(t, env, taskID, "completed")
	if attempt != 1 {
		t.Fatalf("期望 attempt=1，实际 %d", attempt)
	}

	shutdown := startTestConsumers(t, env)
	defer shutdown()

	if err := publishTaskByID(
		context.Background(), env.url, taskID,
	); err != nil {
		t.Fatalf("发布重复消息失败: %v", err)
	}

	waitQueueEmpty(t, env.url)

	attempt, result := waitTaskStatus(
		t, env, taskID, "completed",
	)
	if attempt != 1 {
		t.Fatalf("完成后重复消息导致重复认领，attempt=%d", attempt)
	}
	if !result.Valid || result.String != primeCountValue {
		t.Fatalf("结果被改写: %v", result.String)
	}

	shutdown()
	if n := queueReadyCount(t, env.url); n != 0 {
		t.Fatalf("重复消息未被 ACK，队列剩余: %d", n)
	}
}

// 实验 3：业务执行与数据库结果提交完成、但 ACK 前断连。
// 消息重投后必须识别为已完成，不得重复执行。
func TestConsumerCrashAfterCommitBeforeAck(t *testing.T) {
	env := newTestEnv(t)

	taskID := createTaskFixture(
		t, env, "prime-count", fmt.Sprint(primeLimit),
	)

	// 1. 手工消费消息并保持未 ACK，
	//    模拟“正在处理该消息的 Consumer”。
	conn, ch, deliveries := openManualConsumer(t, env.url)

	if err := publishTaskByID(
		context.Background(), env.url, taskID,
	); err != nil {
		t.Fatalf("发布消息失败: %v", err)
	}

	waitForTaskMessage(t, deliveries, taskID)

	// 2. 在持有未 ACK 消息期间完成业务执行和数据库提交
	svc := task.NewService(env.store)

	outcome, err := svc.ProcessByID(
		context.Background(), 1, taskID,
	)
	if err != nil {
		t.Fatalf("执行任务失败: %v", err)
	}
	if outcome != task.OutcomeCompleted {
		t.Fatalf("期望 completed，实际 outcome=%d", outcome)
	}

	attempt, _ := waitTaskStatus(t, env, taskID, "completed")
	if attempt != 1 {
		t.Fatalf("期望 attempt=1，实际 %d", attempt)
	}

	// 3. 在 ACK 之前断开连接（模拟进程崩溃）
	if err := ch.Close(); err != nil {
		t.Fatalf("关闭 Channel 失败: %v", err)
	}
	conn.Close()

	// 4. 验证消息被 RabbitMQ 重新投递
	conn2, ch2, deliveries2 := openManualConsumer(t, env.url)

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

	// 5. 真实 Consumer 消费重投消息：
	//    任务已完成 → notRunnable → ACK，不再执行
	shutdown := startTestConsumers(t, env)
	defer shutdown()

	waitQueueEmpty(t, env.url)

	attempt, result := waitTaskStatus(
		t, env, taskID, "completed",
	)
	if attempt != 1 {
		t.Fatalf("重投消息导致重复执行，attempt=%d", attempt)
	}
	if !result.Valid || result.String != primeCountValue {
		t.Fatalf("结果被改写: %v", result.String)
	}

	shutdown()
	if n := queueReadyCount(t, env.url); n != 0 {
		t.Fatalf("重投消息未被 ACK，队列剩余: %d", n)
	}
}

// 实验 4：数据库不可用时，Consumer 不得 ACK。
func TestConsumerDoesNotAckWhenDatabaseUnavailable(t *testing.T) {
	env := newTestEnv(t)

	taskID := createTaskFixture(t, env, "prime-count", "1000")

	// 若测试提前失败，兜底清理队列中的消息
	drained := false
	t.Cleanup(func() {
		if !drained {
			drainTaskMessage(t, env.url, taskID)
		}
	})

	// 故障注入：关闭连接池，模拟数据库暂时不可用
	if err := env.store.Close(); err != nil {
		t.Fatalf("关闭数据层失败: %v", err)
	}

	svc := task.NewService(env.store)

	shutdown := startConsumersWith(t, env, svc)
	defer shutdown()

	// 确认 Consumer 真的已连接，避免消息只是躺在队列里造成假通过
	waitQueueConsumers(t, env.url, 1)

	if err := publishTaskByID(
		context.Background(), env.url, taskID,
	); err != nil {
		t.Fatalf("发布消息失败: %v", err)
	}

	// 等待多个 NACK/重投周期（错误路径每次退避 1 秒）
	time.Sleep(3500 * time.Millisecond)

	var status string
	var attempt int

	err := env.db.QueryRow(`
		SELECT status, attempt FROM tasks WHERE id = ?
	`, taskID).Scan(&status, &attempt)
	if err != nil {
		t.Fatalf("查询任务状态失败: %v", err)
	}

	if status != "pending" || attempt != 0 {
		t.Fatalf(
			"数据库不可用时任务不应被认领: status=%s attempt=%d",
			status, attempt,
		)
	}

	// 停止 Consumer 后消息应仍在队列中：证明没有被 ACK
	shutdown()
	waitQueueNotEmpty(t, env.url)

	err = env.db.QueryRow(`
		SELECT status, attempt FROM tasks WHERE id = ?
	`, taskID).Scan(&status, &attempt)
	if err != nil {
		t.Fatalf("查询任务状态失败: %v", err)
	}
	if status != "pending" || attempt != 0 {
		t.Fatalf(
			"任务状态在故障期间被改变: status=%s attempt=%d",
			status, attempt,
		)
	}

	// 消费该消息，验证它确实经历过至少一次 NACK 重投
	// （Redelivered=true），证明 Consumer 收到了消息但拒绝 ACK。
	conn, ch, deliveries := openManualConsumer(t, env.url)
	delivery := waitForTaskMessage(t, deliveries, taskID)

	if !delivery.Redelivered {
		t.Error("期望数据库故障后消息被 NACK 重投（Redelivered=true）")
	}

	if err := delivery.Ack(false); err != nil {
		t.Fatalf("清理测试消息失败: %v", err)
	}
	ch.Close()
	conn.Close()

	drained = true
}

// 实验 5：队列被删除（连接异常）后 Consumer 能重连并重建队列。
func TestConsumerReconnectsAfterQueueLoss(t *testing.T) {
	env := newTestEnv(t)

	shutdown := startTestConsumers(t, env)
	defer shutdown()

	// 先确认 Consumer 已正常工作
	firstID := createTaskFixture(
		t, env, "prime-count", fmt.Sprint(primeLimit),
	)

	if err := publishTaskByID(
		context.Background(), env.url, firstID,
	); err != nil {
		t.Fatalf("发布消息失败: %v", err)
	}

	waitTaskStatus(t, env, firstID, "completed")

	// 故障注入：删除队列，使当前 Consumer 会话失效
	conn, err := mq.Connect(env.url)
	if err != nil {
		t.Fatalf("连接 RabbitMQ 失败: %v", err)
	}

	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		t.Fatalf("打开 Channel 失败: %v", err)
	}

	if _, err := ch.QueueDelete(
		mq.TaskQueue, false, false, false,
	); err != nil {
		ch.Close()
		conn.Close()
		t.Fatalf("删除队列失败: %v", err)
	}
	ch.Close()
	conn.Close()

	// 等待 Consumer 重连并重建队列
	waitQueueRestored(t, env.url)

	// 重连后应能继续处理新消息
	secondID := createTaskFixture(
		t, env, "prime-count", fmt.Sprint(primeLimit),
	)

	if err := publishTaskByID(
		context.Background(), env.url, secondID,
	); err != nil {
		t.Fatalf("重连后发布消息失败: %v", err)
	}

	waitTaskStatus(t, env, secondID, "completed")

	waitQueueEmpty(t, env.url)
	shutdown()
	if n := queueReadyCount(t, env.url); n != 0 {
		t.Fatalf("重连测试结束后队列仍有消息: %d", n)
	}
}

// waitQueueRestored 等待队列被重建。
// passive declare 失败会关闭 Channel，因此每次重试都新建连接。
func waitQueueRestored(t *testing.T, url string) {
	t.Helper()

	deadline := time.Now().Add(taskWaitTimeout)

	for time.Now().Before(deadline) {
		conn, err := mq.Connect(url)
		if err == nil {
			ch, chErr := conn.Channel()

			declared := false
			if chErr == nil {
				_, qErr := ch.QueueDeclarePassive(
					mq.TaskQueue, true, false, false, false, nil,
				)
				declared = qErr == nil
				ch.Close()
			}

			conn.Close()

			if declared {
				return
			}
		}

		time.Sleep(200 * time.Millisecond)
	}

	t.Fatal("Consumer 未重建任务队列（重连失败）")
}

// ==============================
// add-points 业务幂等：业务事务提交后、任务 completed 前崩溃
// ==============================

type businessState struct {
	status      string
	attempt     int
	leaseActive bool
	result      sql.NullString
	points      int64
	operations  int
}

// readBusinessState 读取任务与积分账户的当前状态。
func readBusinessState(
	t *testing.T,
	env *testEnv,
	taskID int64,
	accountID int64,
) businessState {
	t.Helper()

	var state businessState

	err := env.db.QueryRow(`
		SELECT status,
		       attempt,
		       COALESCE(lease_expires_at > NOW(6), 0),
		       result
		FROM tasks
		WHERE id = ?
	`, taskID).Scan(
		&state.status,
		&state.attempt,
		&state.leaseActive,
		&state.result,
	)
	if err != nil {
		t.Fatalf("查询任务状态失败: %v", err)
	}

	err = env.db.QueryRow(`
		SELECT points FROM point_accounts WHERE id = ?
	`, accountID).Scan(&state.points)
	if err != nil {
		t.Fatalf("查询积分账户失败: %v", err)
	}

	state.operations = countRows(
		t, env.db,
		"SELECT COUNT(*) FROM point_operations WHERE task_id = ?",
		taskID,
	)

	return state
}

func logBusinessState(
	t *testing.T,
	stage string,
	state businessState,
) {
	t.Helper()

	t.Logf(
		"[%s] status=%s attempt=%d lease_active=%t result_valid=%t result=%q points=%d operations=%d",
		stage,
		state.status,
		state.attempt,
		state.leaseActive,
		state.result.Valid,
		state.result.String,
		state.points,
		state.operations,
	)
}

// waitTaskDue 等待 next_run_at 到达。
func waitTaskDue(
	t *testing.T,
	env *testEnv,
	taskID int64,
) {
	t.Helper()

	deadline := time.Now().Add(taskWaitTimeout)

	for time.Now().Before(deadline) {
		var due bool

		err := env.db.QueryRow(`
			SELECT (next_run_at IS NOT NULL AND next_run_at <= NOW(6))
			FROM tasks
			WHERE id = ?
		`, taskID).Scan(&due)
		if err != nil {
			t.Fatalf("查询 next_run_at 失败: %v", err)
		}

		if due {
			return
		}

		time.Sleep(100 * time.Millisecond)
	}

	t.Fatalf("等待任务 %d 到达重试时间超时", taskID)
}

// 业务提交后、任务 completed 前 Worker 崩溃：
// Recovery 之后再次执行不得重复增加积分。
func TestAddPointsIdempotentWhenWorkerCrashesBeforeCompletion(
	t *testing.T,
) {
	env := newTestEnv(t)

	const (
		initialPoints int64 = 100
		credit        int64 = 50
	)

	// 使用独立的测试账户，不触碰已有用户数据。
	accountID := time.Now().UnixNano()

	_, err := env.db.Exec(`
		INSERT INTO point_accounts (id, points) VALUES (?, ?)
	`, accountID, initialPoints)
	if err != nil {
		t.Fatalf("创建测试积分账户失败: %v", err)
	}

	t.Cleanup(func() {
		_, _ = env.db.Exec(
			"DELETE FROM point_operations WHERE account_id = ?",
			accountID,
		)
		_, _ = env.db.Exec(
			"DELETE FROM point_accounts WHERE id = ?", accountID,
		)
	})

	insert, err := env.db.Exec(`
		INSERT INTO tasks (user_id, name, description, status)
		VALUES (?, 'add-points', ?, 'pending')
	`, env.userID, fmt.Sprintf("%d:%d", accountID, credit))
	if err != nil {
		t.Fatalf("创建测试任务失败: %v", err)
	}

	taskID, err := insert.LastInsertId()
	if err != nil {
		t.Fatalf("获取测试任务 ID 失败: %v", err)
	}

	t.Cleanup(func() {
		_, _ = env.db.Exec(
			"DELETE FROM point_operations WHERE task_id = ?", taskID,
		)
		_, _ = env.db.Exec(
			"DELETE FROM outbox_events WHERE task_id = ?", taskID,
		)
		_, _ = env.db.Exec("DELETE FROM tasks WHERE id = ?", taskID)
	})

	svc := task.NewServiceWithBusiness(env.store, env.store)

	// 故障注入：业务执行返回、markCompleted 之前 panic，
	// 等价于 Worker 在提交业务事务后被杀掉。
	crashed := false

	svc.SetPostExecutionHook(func(id int64) {
		if id != taskID {
			return
		}

		crashed = true
		panic("simulated worker crash before completion")
	})

	// 阶段 1：执行业务并模拟崩溃。
	// 这里的 recover 只为让测试进程继续检查数据库；
	// 生产环境中该 panic 会直接终止 Worker 进程。
	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal(
					"期望在业务提交后模拟崩溃，但 ProcessByID 正常返回",
				)
			}
		}()

		if _, err := svc.ProcessByID(
			context.Background(), 1, taskID,
		); err != nil {
			t.Fatalf("ProcessByID 返回错误: %v", err)
		}
	}()

	if !crashed {
		t.Fatal("故障注入钩子未触发")
	}

	state := readBusinessState(t, env, taskID, accountID)
	logBusinessState(t, "阶段1 崩溃后", state)

	// 业务已提交，但任务仍处于 running
	if state.status != "running" || state.attempt != 1 {
		t.Fatalf(
			"崩溃后期望 running/attempt=1，实际 %s/%d",
			state.status, state.attempt,
		)
	}
	if !state.leaseActive {
		t.Fatal("崩溃后租约应仍然有效")
	}
	if state.result.Valid {
		t.Fatal("崩溃后任务不应有完成结果")
	}
	if state.points != initialPoints+credit {
		t.Fatalf(
			"首次执行后期望 points=%d，实际 %d",
			initialPoints+credit, state.points,
		)
	}
	if state.operations != 1 {
		t.Fatalf(
			"首次执行后期望 1 条操作记录，实际 %d",
			state.operations,
		)
	}

	// 阶段 2：模拟租约过期，调用真实 Recovery。
	_, err = env.db.Exec(`
		UPDATE tasks
		SET lease_expires_at = DATE_SUB(NOW(6), INTERVAL 1 SECOND)
		WHERE id = ?
	`, taskID)
	if err != nil {
		t.Fatalf("模拟租约过期失败: %v", err)
	}

	failedCount, retriedCount, err := env.store.RecoverExpired(
		context.Background(),
	)
	if err != nil {
		t.Fatalf("Recovery 失败: %v", err)
	}

	t.Logf(
		"[阶段2 Recovery] failed=%d retried=%d",
		failedCount, retriedCount,
	)

	state = readBusinessState(t, env, taskID, accountID)
	logBusinessState(t, "阶段2 Recovery 后", state)

	if state.status != "pending" || state.attempt != 1 {
		t.Fatalf(
			"Recovery 后期望 pending/attempt=1，实际 %s/%d",
			state.status, state.attempt,
		)
	}
	if state.points != initialPoints+credit {
		t.Fatalf(
			"Recovery 不应改变积分，期望 %d，实际 %d",
			initialPoints+credit, state.points,
		)
	}

	// 阶段 3：等待重试时间到达，再次执行同一任务。
	svc.SetPostExecutionHook(nil)
	waitTaskDue(t, env, taskID)

	outcome, err := svc.ProcessByID(
		context.Background(), 2, taskID,
	)
	if err != nil {
		t.Fatalf("第二次执行失败: %v", err)
	}
	if outcome != task.OutcomeCompleted {
		t.Fatalf("第二次执行期望 completed，实际 outcome=%d", outcome)
	}

	// 阶段 4：最终状态。
	state = readBusinessState(t, env, taskID, accountID)
	logBusinessState(t, "阶段4 再次执行后", state)

	if state.status != "completed" || state.attempt != 2 {
		t.Fatalf(
			"最终期望 completed/attempt=2，实际 %s/%d",
			state.status, state.attempt,
		)
	}
	if !state.result.Valid ||
		!strings.Contains(state.result.String, "applied=false") {
		t.Fatalf(
			"期望结果标识 applied=false，实际 %q",
			state.result.String,
		)
	}
	if state.points != initialPoints+credit {
		t.Fatalf(
			"积分被重复增加：期望 %d，实际 %d",
			initialPoints+credit, state.points,
		)
	}
	if state.operations != 1 {
		t.Fatalf(
			"期望只有 1 条操作记录，实际 %d",
			state.operations,
		)
	}
	if state.leaseActive {
		t.Fatal("完成后租约应被清空")
	}
}

// Idempotency-Key 缺失或格式非法时返回 400。
func TestIdempotencyKeyValidation(t *testing.T) {
	env := newTestEnv(t)
	srv := newTestServer(t, env)

	body := createBody(uniqueName(t), "1000")

	cases := []struct {
		name string
		key  string
	}{
		{name: "missing", key: ""},
		{name: "too long", key: strings.Repeat("k", 129)},
		{name: "invalid character", key: "has space"},
		{name: "invalid symbol", key: "bad/key"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			status, _ := postTask(t, srv, tc.key, body)
			if status != http.StatusBadRequest {
				t.Fatalf(
					"期望 400，实际 %d", status,
				)
			}
		})
	}
}
