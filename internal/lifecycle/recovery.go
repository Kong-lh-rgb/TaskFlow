package lifecycle

import (
	"context"
	"log"
	"sync"
	"time"

	"taskflow/internal/metrics"
	"taskflow/internal/store"
)

// StartRecovery 启动故障恢复循环。
func StartRecovery(
	ctx context.Context,
	st *store.Store,
	m *metrics.Metrics,
	wg *sync.WaitGroup,
) {
	wg.Add(1)

	go func() {
		defer wg.Done()

		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()

		log.Println("Recovery started")

		// 启动时立即检查一次，
		// 恢复上次进程退出后遗留的过期任务。
		recoverExpiredTasks(ctx, st, m)

		for {
			select {
			case <-ctx.Done():
				return

			case <-ticker.C:
				recoverExpiredTasks(ctx, st, m)
			}
		}
	}()
}

func recoverExpiredTasks(
	ctx context.Context,
	st *store.Store,
	m *metrics.Metrics,
) {
	failed, retried, err := st.RecoverExpired(ctx)
	if err != nil {
		if ctx.Err() == nil {
			log.Printf("Recovery failed: %v", err)
		}
		m.Recovery("error", 1)
	}

	if failed > 0 {
		m.Recovery("failed_permanently", int(failed))
	}
	if retried > 0 {
		m.Recovery("retry_scheduled", int(retried))
	}

	if failed > 0 || retried > 0 {
		log.Printf(
			"Recovery: failed=%d scheduled_retry=%d",
			failed, retried,
		)
	}
}
