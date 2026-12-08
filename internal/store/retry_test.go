package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func mysqlErr(number uint16) error {
	return &mysql.MySQLError{
		Number:  number,
		Message: "injected transient error",
	}
}

func mysqlNumber(err error) uint16 {
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) {
		return mysqlErr.Number
	}
	return 0
}

func TestExecWithRetryRetriesDeadlock(t *testing.T) {
	var attempts int

	ok, err := (&Store{}).execWithRetry(
		context.Background(), "test_deadlock",
		func(context.Context) (bool, error) {
			attempts++
			if attempts < 3 {
				return false, mysqlErr(1213)
			}
			return true, nil
		},
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !ok {
		t.Fatal("expected ok")
	}
	if attempts != 3 {
		t.Fatalf("attempts=%d want=3", attempts)
	}
}

func TestExecWithRetryRetriesLockWaitTimeout(t *testing.T) {
	var attempts int

	ok, err := (&Store{}).execWithRetry(
		context.Background(), "test_lock_wait",
		func(context.Context) (bool, error) {
			attempts++
			if attempts < 2 {
				return false, mysqlErr(1205)
			}
			return true, nil
		},
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !ok || attempts != 2 {
		t.Fatalf("ok=%v attempts=%d", ok, attempts)
	}
}

func TestExecWithRetryStopsAfterBoundedAttempts(t *testing.T) {
	var attempts int

	_, err := (&Store{}).execWithRetry(
		context.Background(), "test_exhausted",
		func(context.Context) (bool, error) {
			attempts++
			return false, mysqlErr(1213)
		},
	)
	if err == nil {
		t.Fatal("expected error after retry exhaustion")
	}
	if mysqlNumber(err) != 1213 {
		t.Fatalf("unexpected error: %v", err)
	}
	if attempts != maxTxRetries+1 {
		t.Fatalf("attempts=%d want=%d", attempts, maxTxRetries+1)
	}
}

func TestExecWithRetryDoesNotRetryOtherErrors(t *testing.T) {
	var attempts int

	nonRetryable := mysqlErr(1062)

	_, err := (&Store{}).execWithRetry(
		context.Background(), "test_non_retryable",
		func(context.Context) (bool, error) {
			attempts++
			return false, nonRetryable
		},
	)
	if !errors.Is(err, nonRetryable) {
		t.Fatalf("unexpected error: %v", err)
	}
	if attempts != 1 {
		t.Fatalf("attempts=%d want=1", attempts)
	}
}

func TestExecWithRetryHonorsCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	called := false
	_, err := (&Store{}).execWithRetry(
		ctx, "test_cancelled",
		func(context.Context) (bool, error) {
			called = true
			return true, nil
		},
	)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("unexpected error: %v", err)
	}
	if called {
		t.Fatal("operation must not run with cancelled context")
	}
}

func TestRetryDelayIsBoundedAndJittered(t *testing.T) {
	for attempt := 1; attempt <= maxTxRetries; attempt++ {
		base := retryBaseDelay
		for i := 1; i < attempt; i++ {
			base *= 2
			if base >= retryMaxDelay {
				base = retryMaxDelay
				break
			}
		}

		delay := retryDelay(attempt)
		if delay < base || delay > base+base/2 {
			t.Fatalf(
				"attempt=%d delay=%s not in [%s, %s]",
				attempt, delay, base, base+base/2,
			)
		}
	}

	if time.Duration(0) == retryDelay(1) {
		t.Fatal("retry delay should be positive")
	}
}
