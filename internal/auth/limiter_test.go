package auth

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newTestLimiter(t *testing.T) (*RedisLimiter, *miniredis.Miniredis, *redis.Client) {
	t.Helper()

	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { client.Close() })

	return NewRedisLimiter(client), mr, client
}

func TestLimiterRejectsAfterLimit(t *testing.T) {
	limiter, _, _ := newTestLimiter(t)
	ctx := context.Background()

	for i := 0; i < 3; i++ {
		decision, err := limiter.Allow(ctx, "user:1", 3, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if !decision.Allowed {
			t.Fatalf("request %d should be allowed", i+1)
		}
	}

	decision, err := limiter.Allow(ctx, "user:1", 3, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if decision.Allowed {
		t.Fatal("fourth request must be rejected")
	}
	if decision.Count != 4 {
		t.Fatalf("expected count 4, got %d", decision.Count)
	}
	if decision.RetryAfter <= 0 || decision.RetryAfter > time.Minute {
		t.Fatalf("unexpected retry-after: %s", decision.RetryAfter)
	}
}

func TestLimiterIsAtomicUnderConcurrency(t *testing.T) {
	limiter, _, _ := newTestLimiter(t)
	ctx := context.Background()

	const (
		limit       = 10
		concurrency = 100
	)

	var allowed atomic.Int64
	var rejected atomic.Int64
	var wg sync.WaitGroup

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			decision, err := limiter.Allow(
				ctx, "concurrent", limit, time.Minute,
			)
			if err != nil {
				t.Errorf("limiter error: %v", err)
				return
			}
			if decision.Allowed {
				allowed.Add(1)
			} else {
				rejected.Add(1)
			}
		}()
	}
	wg.Wait()

	if got := allowed.Load(); got != limit {
		t.Fatalf("allowed=%d, want exactly %d", got, limit)
	}
	if got := rejected.Load(); got != concurrency-limit {
		t.Fatalf("rejected=%d, want %d", got, concurrency-limit)
	}
}

func TestLimiterReturnsUnavailableWhenRedisIsDown(t *testing.T) {
	limiter, mr, _ := newTestLimiter(t)
	mr.Close()

	_, err := limiter.Allow(
		context.Background(), "down", 5, time.Minute,
	)
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable, got %v", err)
	}
}

func TestLimiterSeparatesKeys(t *testing.T) {
	limiter, _, _ := newTestLimiter(t)
	ctx := context.Background()

	for i := 0; i < 2; i++ {
		if _, err := limiter.Allow(ctx, "alice", 2, time.Minute); err != nil {
			t.Fatal(err)
		}
		if _, err := limiter.Allow(ctx, "bob", 2, time.Minute); err != nil {
			t.Fatal(err)
		}
	}

	alice, _ := limiter.Allow(ctx, "alice", 2, time.Minute)
	bob, _ := limiter.Allow(ctx, "bob", 2, time.Minute)
	if alice.Allowed || bob.Allowed {
		t.Fatalf("both users should be limited independently: alice=%+v bob=%+v", alice, bob)
	}
}
