package store

import (
	"context"
	"errors"
	"log"
	"math/rand/v2"
	"time"

	"github.com/go-sql-driver/mysql"
)

const (
	// 1 次初始尝试 + 3 次重试。
	maxTxRetries = 3

	retryBaseDelay = 5 * time.Millisecond
	retryMaxDelay  = 50 * time.Millisecond
)

// isRetryableTxError 只识别确定会回滚整个语句/事务的错误。
//
//   - 1213: deadlock found（InnoDB 已回滚事务）
//   - 1205: lock wait timeout（语句被回滚）
//
// 对单条 autocommit UPDATE，重试会开启新的隐式事务；
// 对显式事务，调用方必须重新 BeginTx（当前没有对显式事务使用该 helper）。
func isRetryableTxError(err error) (bool, string) {
	var mysqlErr *mysql.MySQLError
	if !errors.As(err, &mysqlErr) {
		return false, ""
	}

	switch mysqlErr.Number {
	case 1213:
		return true, "deadlock"
	case 1205:
		return true, "lock_wait_timeout"
	default:
		return false, ""
	}
}

// execWithRetry 对有界重试适合的瞬时锁错误。
//
// fn 必须是幂等的数据库写操作。任务完成/失败/重试更新都带
// status + attempt + lease 条件，因此重试不会把旧结果写进新 attempt。
// 这里只重试数据库语句，不会重新执行 Executor。
func (s *Store) execWithRetry(
	ctx context.Context,
	operation string,
	fn func(context.Context) (bool, error),
) (bool, error) {
	var lastErr error

	for attempt := 0; attempt <= maxTxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return false, err
		}

		if attempt > 0 {
			delay := retryDelay(attempt)
			_, reason := isRetryableTxError(lastErr)
			log.Printf(
				"store retry: operation=%s reason=%s attempt=%d/%d delay=%s error=%v",
				operation, reason, attempt, maxTxRetries, delay, lastErr,
			)

			select {
			case <-ctx.Done():
				return false, ctx.Err()
			case <-time.After(delay):
			}
		}

		ok, err := fn(ctx)
		if err == nil {
			return ok, nil
		}

		retryable, _ := isRetryableTxError(err)
		if !retryable {
			return false, err
		}

		lastErr = err
	}

	return false, lastErr
}

// retryDelay 使用指数退避 + 抖动，避免多个 Worker 同时重试再次相撞。
func retryDelay(attempt int) time.Duration {
	delay := retryBaseDelay
	for i := 1; i < attempt; i++ {
		delay *= 2
		if delay >= retryMaxDelay {
			delay = retryMaxDelay
			break
		}
	}

	// [0, delay/2] 的抖动。
	jitter := time.Duration(rand.Int64N(int64(delay/2) + 1))

	return delay + jitter
}
