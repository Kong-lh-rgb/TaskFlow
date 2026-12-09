// Package lifecycle 负责后台循环的启动与停止：
// Worker Pool、Recovery、Outbox Publisher。
package lifecycle

import (
	"context"
	"log"
	"math/rand/v2"
	"sync"
	"time"
)

// DefaultWorkerCount 是 MySQL 轮询 Worker 的默认数量。
// 本次优化不改变执行并发数量，仍然由该常量控制。
const DefaultWorkerCount = 10

const (
	defaultIdleMin  = 100 * time.Millisecond
	defaultIdleMax  = time.Second
	defaultErrorMin = 200 * time.Millisecond
	defaultErrorMax = 5 * time.Second
)

// PollConfig 控制 Worker 的认领节奏：
//
//   - 有任务时连续认领，不等待；
//   - 没有任务时从 IdleMin 开始指数退避，封顶 IdleMax；
//   - 数据库错误时从 ErrorMin 开始指数退避，封顶 ErrorMax，
//     避免数据库故障期间忙循环。
//
// 每个 poller 持有独立的退避状态，因此任务到达时最多只有个别 poller
// 处于较长的空闲等待，其余 poller 会更早发现新任务。
type PollConfig struct {
	IdleMin  time.Duration
	IdleMax  time.Duration
	ErrorMin time.Duration
	ErrorMax time.Duration
}

// withDefaults 填充未配置的字段，并保证 max >= min。
func (c PollConfig) withDefaults() PollConfig {
	if c.IdleMin <= 0 {
		c.IdleMin = defaultIdleMin
	}
	if c.IdleMax <= 0 {
		c.IdleMax = defaultIdleMax
	}
	if c.ErrorMin <= 0 {
		c.ErrorMin = defaultErrorMin
	}
	if c.ErrorMax <= 0 {
		c.ErrorMax = defaultErrorMax
	}

	if c.IdleMax < c.IdleMin {
		c.IdleMax = c.IdleMin
	}
	if c.ErrorMax < c.ErrorMin {
		c.ErrorMax = c.ErrorMin
	}

	return c
}

// TaskProcessor 是 Worker 依赖的任务处理接口。
// *task.Service 实现该方法；测试可以注入 fake。
type TaskProcessor interface {
	// ProcessNext 认领并执行一个任务。
	// claimed=false 表示当前没有可认领的任务；
	// claimed=true 表示认领到了一个任务（即使执行/落库返回错误）。
	ProcessNext(ctx context.Context, workerID int) (claimed bool, err error)
}

// StartWorkers 启动 Worker Pool。
func StartWorkers(
	ctx context.Context,
	stop <-chan struct{},
	proc TaskProcessor,
	count int,
	cfg PollConfig,
	wg *sync.WaitGroup,
) {
	if count <= 0 {
		count = DefaultWorkerCount
	}
	cfg = cfg.withDefaults()

	for i := 1; i <= count; i++ {
		wg.Add(1)
		go workerLoop(ctx, stop, proc, i, cfg, wg)
	}
}

// workerLoop 连续认领任务：
//
//   - 认领到任务：立即尝试下一个，不等待；
//   - 没有任务：指数退避（空闲压力）；
//   - 数据库错误：指数退避（故障保护），不与空闲退避混用。
//
// stop / ctx 关闭后不再发起新的认领；正在执行的 ProcessNext
// 仍按原有语义由上层 drain/cancel 处理。
func workerLoop(
	ctx context.Context,
	stop <-chan struct{},
	proc TaskProcessor,
	workerID int,
	cfg PollConfig,
	wg *sync.WaitGroup,
) {
	defer wg.Done()

	idle := newBackoff(cfg.IdleMin, cfg.IdleMax)
	failure := newBackoff(cfg.ErrorMin, cfg.ErrorMax)

	log.Printf("Worker %d started", workerID)

	for {
		if stopped(ctx, stop) {
			log.Printf("Worker %d stopped", workerID)
			return
		}

		claimed, err := proc.ProcessNext(ctx, workerID)

		if stopped(ctx, stop) {
			log.Printf("Worker %d stopped", workerID)
			return
		}

		if err != nil {
			log.Printf("Worker %d error: %v", workerID, err)

			if !waitWithStop(ctx, stop, failure.next()) {
				log.Printf("Worker %d stopped", workerID)
				return
			}
			continue
		}

		if claimed {
			// 有任务可做：立即继续认领，不引入固定 ticker 延迟。
			idle.reset()
			failure.reset()
			continue
		}

		// 队列为空：没有错误，重置错误退避，进入空闲退避。
		failure.reset()

		if !waitWithStop(ctx, stop, idle.next()) {
			log.Printf("Worker %d stopped", workerID)
			return
		}
	}
}

func stopped(ctx context.Context, stop <-chan struct{}) bool {
	select {
	case <-ctx.Done():
		return true
	case <-stop:
		return true
	default:
		return false
	}
}

// waitWithStop 在等待退避时响应 shutdown/cancel，避免退出被最长退避拖住。
func waitWithStop(
	ctx context.Context,
	stop <-chan struct{},
	delay time.Duration,
) bool {
	if delay <= 0 {
		return !stopped(ctx, stop)
	}

	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-stop:
		return false
	case <-timer.C:
		return true
	}
}

// backoff 是一个简单的指数退避状态机。
// 第一次使用 min；之后每次翻倍，封顶 max；reset 回到 min。
type backoff struct {
	min     time.Duration
	max     time.Duration
	current time.Duration
}

func newBackoff(min, max time.Duration) *backoff {
	if min <= 0 {
		min = defaultIdleMin
	}
	if max < min {
		max = min
	}

	return &backoff{min: min, max: max}
}

func (b *backoff) reset() {
	b.current = 0
}

func (b *backoff) next() time.Duration {
	if b.current == 0 {
		b.current = b.min
	} else {
		b.current *= 2
		if b.current > b.max {
			b.current = b.max
		}
	}

	// 加少量抖动，避免多个 poller 在同一时刻反复扫库；
	// 抖动上限为当前退避的 25%，且最终不超过 max。
	jitterMax := b.current / 4
	if jitterMax <= 0 {
		return b.current
	}

	delay := b.current + time.Duration(rand.Int64N(int64(jitterMax)+1))
	if delay > b.max {
		delay = b.max
	}

	return delay
}
