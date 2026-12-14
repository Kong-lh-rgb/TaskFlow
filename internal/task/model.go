package task

import "time"

// Task 是任务的对外视图，同时也是 HTTP 响应结构。
type Task struct {
	ID          int64     `json:"id"`
	UserID      int64     `json:"user_id"`
	Name        string    `json:"name"`
	Description string    `json:"description"`
	Status      string    `json:"status"`
	Attempt     int       `json:"attempt"`
	MaxAttempts int       `json:"max_attempts"`
	Result      *string   `json:"result"`
	CreatedAt   time.Time `json:"created_at"`
	LeaseOwner  *string   `json:"lease_owner,omitempty"`
}

// Message 是 RabbitMQ 中的任务通知，只承载任务 ID。
type Message struct {
	TaskID int64 `json:"task_id"`
}

// Event 是一条待发布的 Transactional Outbox 事件。
type Event struct {
	ID     int64
	TaskID int64
}

// Outcome 表示一次任务处理的结果。
// 轮询 Worker 只关心 error；
// Consumer 用它决定 ACK 还是 NACK。
type Outcome int

const (
	// OutcomeUnknown 仅在同时返回 error 时使用。
	OutcomeUnknown Outcome = iota

	// OutcomeNoTask 轮询时没有可领取的任务。
	OutcomeNoTask

	// OutcomeCompleted 执行成功，结果已持久化。
	OutcomeCompleted

	// OutcomeRetryScheduled 执行失败，已安排重试。
	OutcomeRetryScheduled

	// OutcomeFailed 执行失败且已达到最大次数。
	OutcomeFailed

	// OutcomeLeaseLost 执行期间租约丢失，结果已放弃。
	OutcomeLeaseLost

	// OutcomeCancelled 执行被上下文取消。
	OutcomeCancelled

	// OutcomeNotRunnable 指定任务当前不可执行：
	// 不存在、已完成、已失败、正在执行或尚未到重试时间。
	OutcomeNotRunnable
)
