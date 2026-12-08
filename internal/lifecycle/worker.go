// Package lifecycle 负责后台循环的启动与停止：
// Worker Pool、Recovery、Outbox Publisher。
package lifecycle

import (
	"context"
	"log"
	"sync"
	"time"

	"taskflow/internal/task"
)

// DefaultWorkerCount 是 MySQL 轮询 Worker 的默认数量。
const DefaultWorkerCount = 10

// StartWorkers 启动 Worker Pool。
func StartWorkers(
	ctx context.Context,
	stop <-chan struct{},
	svc *task.Service,
	count int,
	wg *sync.WaitGroup,
) {
	for i := 1; i <= count; i++ {
		wg.Add(1)
		go workerLoop(ctx, stop, svc, i, wg)
	}
}

// workerLoop 定期领取任务。
func workerLoop(
	ctx context.Context,
	stop <-chan struct{},
	svc *task.Service,
	workerID int,
	wg *sync.WaitGroup,
) {
	defer wg.Done()

	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	log.Printf("Worker %d started", workerID)

	for {
		// 优先检查停止信号
		select {
		case <-stop:
			log.Printf("Worker %d stopped", workerID)
			return
		case <-ctx.Done():
			return
		default:
		}

		select {
		case <-stop:
			log.Printf("Worker %d stopped", workerID)
			return

		case <-ctx.Done():
			return

		case <-ticker.C:
			// 领取任务前再次检查
			select {
			case <-stop:
				return
			case <-ctx.Done():
				return
			default:
			}

			if err := svc.ProcessNext(ctx, workerID); err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf(
					"Worker %d error: %v",
					workerID, err,
				)
			}
		}
	}
}
