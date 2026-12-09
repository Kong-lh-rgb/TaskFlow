package lifecycle

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type fakeProcessor struct {
	mu     sync.Mutex
	calls  []time.Time
	after  int
	stop   chan struct{}
	once   sync.Once
	called chan struct{}
	first  sync.Once
	result func(call int) (bool, error)
}

func (f *fakeProcessor) ProcessNext(
	context.Context, int,
) (bool, error) {
	f.mu.Lock()
	call := len(f.calls)
	f.calls = append(f.calls, time.Now())
	f.mu.Unlock()

	if f.called != nil {
		f.first.Do(func() { close(f.called) })
	}

	if f.after > 0 && call+1 >= f.after {
		f.once.Do(func() { close(f.stop) })
	}

	return f.result(call)
}

func (f *fakeProcessor) callTimes() []time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()

	out := make([]time.Time, len(f.calls))
	copy(out, f.calls)
	return out
}

func runFakeWorker(
	t *testing.T,
	cfg PollConfig,
	fake *fakeProcessor,
	stop chan struct{},
) ([]time.Time, time.Duration) {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(1)

	started := time.Now()
	go workerLoop(ctx, stop, fake, 1, cfg, &wg)
	wg.Wait()

	return fake.callTimes(), time.Since(started)
}

// TestWorkerLoopIdleBackoff 验证空闲时指数退避，而不是固定/忙循环。
func TestWorkerLoopIdleBackoff(t *testing.T) {
	stop := make(chan struct{})
	fake := &fakeProcessor{
		after: 6,
		stop:  stop,
		result: func(int) (bool, error) {
			return false, nil
		},
	}

	times, _ := runFakeWorker(t, PollConfig{
		IdleMin:  10 * time.Millisecond,
		IdleMax:  40 * time.Millisecond,
		ErrorMin: 10 * time.Millisecond,
		ErrorMax: 40 * time.Millisecond,
	}, fake, stop)

	if len(times) != 6 {
		t.Fatalf("calls=%d want=6", len(times))
	}

	intervals := intervalsBetween(times)

	for i, d := range intervals {
		if d < 5*time.Millisecond {
			t.Fatalf("interval %d too short: %s", i, d)
		}
		if d > 200*time.Millisecond {
			t.Fatalf("interval %d too long: %s", i, d)
		}
	}

	// 10ms → 20ms → 40ms → 40ms → 40ms（允许调度抖动）。
	for i := 2; i < len(intervals); i++ {
		if intervals[i] < 30*time.Millisecond {
			t.Fatalf(
				"interval %d=%s, expected backoff near cap",
				i, intervals[i],
			)
		}
	}
}

// TestWorkerLoopContinuousBacklog 验证有持续积压时立即继续认领，
// 不插入 500ms 固定等待。
func TestWorkerLoopContinuousBacklog(t *testing.T) {
	stop := make(chan struct{})
	fake := &fakeProcessor{
		after: 1000,
		stop:  stop,
		result: func(int) (bool, error) {
			return true, nil
		},
	}

	times, elapsed := runFakeWorker(t, PollConfig{
		IdleMin:  100 * time.Millisecond,
		IdleMax:  time.Second,
		ErrorMin: 100 * time.Millisecond,
		ErrorMax: time.Second,
	}, fake, stop)

	if len(times) != 1000 {
		t.Fatalf("calls=%d want=1000", len(times))
	}
	if elapsed > time.Second {
		t.Fatalf(
			"continuous backlog took %s; looks like a fixed delay remains",
			elapsed,
		)
	}
}

// TestWorkerLoopErrorBackoff 验证数据库错误时退避，不会忙循环。
func TestWorkerLoopErrorBackoff(t *testing.T) {
	stop := make(chan struct{})
	fake := &fakeProcessor{
		after: 5,
		stop:  stop,
		result: func(int) (bool, error) {
			return false, errors.New("database unavailable")
		},
	}

	times, elapsed := runFakeWorker(t, PollConfig{
		IdleMin:  10 * time.Millisecond,
		IdleMax:  40 * time.Millisecond,
		ErrorMin: 10 * time.Millisecond,
		ErrorMax: 40 * time.Millisecond,
	}, fake, stop)

	if len(times) != 5 {
		t.Fatalf("calls=%d want=5", len(times))
	}

	// 10 + 20 + 40 + 40 ≈ 110ms；下限留出调度抖动。
	if elapsed < 50*time.Millisecond {
		t.Fatalf("error backoff too fast: %s", elapsed)
	}

	intervals := intervalsBetween(times)
	for i, d := range intervals {
		if d < 5*time.Millisecond {
			t.Fatalf("error interval %d too short: %s", i, d)
		}
	}
	if intervals[len(intervals)-1] < 25*time.Millisecond {
		t.Fatalf(
			"last error interval=%s, expected backoff near cap",
			intervals[len(intervals)-1],
		)
	}
}

// TestWorkerLoopStopsDuringIdleWait 模拟 SIGTERM：main 关闭 stop 后，
// 空闲等待必须立即退出，而不是等完最长退避。
func TestWorkerLoopStopsDuringIdleWait(t *testing.T) {
	stop := make(chan struct{})
	called := make(chan struct{})
	fake := &fakeProcessor{
		stop:   stop,
		called: called,
		result: func(int) (bool, error) {
			return false, nil
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(1)
	go workerLoop(ctx, stop, fake, 1, PollConfig{
		IdleMin:  time.Second,
		IdleMax:  time.Second,
		ErrorMin: time.Second,
		ErrorMax: time.Second,
	}, &wg)

	select {
	case <-called:
	case <-time.After(time.Second):
		t.Fatal("worker did not make the first claim")
	}

	// 让 worker 进入 1s 的空闲等待。
	time.Sleep(20 * time.Millisecond)

	start := time.Now()
	close(stop)

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		if elapsed := time.Since(start); elapsed > 300*time.Millisecond {
			t.Fatalf("stop took too long: %s", elapsed)
		}
	case <-time.After(time.Second):
		t.Fatal("worker did not stop after stop signal")
	}
}

// TestWorkerLoopStopsOnContextCancel 覆盖 shutdown 超时后取消 context 的路径。
func TestWorkerLoopStopsOnContextCancel(t *testing.T) {
	stop := make(chan struct{})
	called := make(chan struct{})
	fake := &fakeProcessor{
		stop:   stop,
		called: called,
		result: func(int) (bool, error) {
			return false, nil
		},
	}

	ctx, cancel := context.WithCancel(context.Background())

	var wg sync.WaitGroup
	wg.Add(1)
	go workerLoop(ctx, stop, fake, 1, PollConfig{
		IdleMin:  time.Second,
		IdleMax:  time.Second,
		ErrorMin: time.Second,
		ErrorMax: time.Second,
	}, &wg)

	select {
	case <-called:
	case <-time.After(time.Second):
		t.Fatal("worker did not make the first claim")
	}

	time.Sleep(20 * time.Millisecond)
	start := time.Now()
	cancel()

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		if elapsed := time.Since(start); elapsed > 300*time.Millisecond {
			t.Fatalf("cancel took too long: %s", elapsed)
		}
	case <-time.After(time.Second):
		t.Fatal("worker did not stop after context cancel")
	}
}

func TestPollConfigDefaults(t *testing.T) {
	cfg := PollConfig{}.withDefaults()

	if cfg.IdleMin != 100*time.Millisecond ||
		cfg.IdleMax != time.Second ||
		cfg.ErrorMin != 200*time.Millisecond ||
		cfg.ErrorMax != 5*time.Second {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}

	cfg = PollConfig{
		IdleMin: 2 * time.Second,
		IdleMax: time.Second,
	}.withDefaults()

	if cfg.IdleMax != 2*time.Second {
		t.Fatalf("idle max should be raised to min: %+v", cfg)
	}
}

func TestBackoffSequence(t *testing.T) {
	b := newBackoff(10*time.Millisecond, 40*time.Millisecond)

	expect := []time.Duration{
		10 * time.Millisecond,
		20 * time.Millisecond,
		40 * time.Millisecond,
		40 * time.Millisecond,
	}

	for i, base := range expect {
		got := b.next()
		if got < base {
			t.Fatalf("step %d=%s below base %s", i, got, base)
		}
		if got > 40*time.Millisecond {
			t.Fatalf("step %d=%s exceeds max", i, got)
		}
	}

	b.reset()
	if got := b.next(); got < 10*time.Millisecond ||
		got > 40*time.Millisecond {
		t.Fatalf("after reset got %s", got)
	}
}

func intervalsBetween(times []time.Time) []time.Duration {
	out := make([]time.Duration, 0, len(times)-1)
	for i := 1; i < len(times); i++ {
		out = append(out, times[i].Sub(times[i-1]))
	}
	return out
}
