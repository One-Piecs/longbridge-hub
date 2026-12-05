package hub

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type priorityTestUpstream struct {
	stubSubUpstream
	calls atomic.Int64
	order chan string
}

func (u *priorityTestUpstream) Depth(_ context.Context, symbol string) (NormalizedDepth, error) {
	u.calls.Add(1)
	u.order <- "shared"
	return NormalizedDepth{Symbol: symbol}, nil
}

func TestSharedQueuedRequestPromotesForHighPriorityWaiter(t *testing.T) {
	u := &priorityTestUpstream{order: make(chan string, 2)}
	cfg := makeTestConfig("unused")
	cfg.MaxConcurrent = 1
	gw := NewMarketGateway(MarketGatewayOptions{Upstream: u, Config: cfg})
	defer gw.Close()
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	started := make(chan struct{})
	go func() {
		_, _ = gw.Limiter.Do(t.Context(), PriorityHigh, "blocker", func(context.Context) (any, error) {
			close(started)
			<-release
			return nil, nil
		})
	}()
	<-started
	go func() {
		_, _ = gw.Limiter.Do(t.Context(), PriorityLow, "other", func(context.Context) (any, error) {
			u.order <- "other"
			return nil, nil
		})
	}()
	waitUntil := func(predicate func() bool) {
		t.Helper()
		deadline := time.Now().Add(time.Second)
		for !predicate() {
			if time.Now().After(deadline) {
				t.Fatal("timed out waiting for queued task")
			}
			time.Sleep(time.Millisecond)
		}
	}
	waitUntil(func() bool { return gw.Limiter.Stats().QueuedLow == 1 })
	results := make(chan error, 2)
	go func() { _, err := gw.GetDepth(t.Context(), "SOXL.US", PriorityLow); results <- err }()
	waitUntil(func() bool { return gw.Limiter.Stats().QueuedLow == 2 })
	go func() { _, err := gw.GetDepth(t.Context(), "SOXL.US", PriorityHigh); results <- err }()
	waitUntil(func() bool {
		gw.sfDepth.mu.Lock()
		defer gw.sfDepth.mu.Unlock()
		call := gw.sfDepth.inflight["depth:SOXL.US"]
		return call != nil && call.waiters == 2
	})
	waitUntil(func() bool { return gw.Limiter.Stats().QueuedHigh == 1 })
	releaseOnce.Do(func() { close(release) })
	for _, want := range []string{"shared", "other"} {
		select {
		case got := <-u.order:
			if got != want {
				t.Fatalf("execution order: got %s, want %s", got, want)
			}
		case <-time.After(time.Second):
			t.Fatal("queued task did not execute")
		}
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if got := u.calls.Load(); got != 1 {
		t.Fatalf("upstream calls=%d, want 1", got)
	}
}

func TestPriorityPromotionBeforeTaskEntersQueue(t *testing.T) {
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 1, MaxQueueSize: 10})
	defer limiter.Close()
	blockerStarted := make(chan struct{})
	blockerRelease := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(blockerRelease) })
	go func() {
		_, _ = limiter.Do(t.Context(), PriorityHigh, "blocker", func(context.Context) (any, error) {
			close(blockerStarted)
			<-blockerRelease
			return nil, nil
		})
	}()
	<-blockerStarted
	sf := NewSingleflight[string]()
	functionStarted := make(chan struct{})
	allowQueue := make(chan struct{})
	var allowOnce sync.Once
	defer allowOnce.Do(func() { close(allowQueue) })
	var calls atomic.Int64
	fn := func(ctx context.Context) (string, error) {
		close(functionStarted)
		<-allowQueue
		return ScheduleTyped(limiter, ctx, PriorityLow, "shared", func(context.Context) (string, error) {
			calls.Add(1)
			return "ok", nil
		})
	}
	results := make(chan error, 2)
	go func() { _, _, err := sf.DoPriority(t.Context(), "key", PriorityLow, fn); results <- err }()
	<-functionStarted
	go func() { _, _, err := sf.DoPriority(t.Context(), "key", PriorityHigh, fn); results <- err }()
	deadline := time.Now().Add(time.Second)
	for {
		sf.mu.Lock()
		call := sf.inflight["key"]
		joined := call != nil && call.waiters == 2
		sf.mu.Unlock()
		if joined {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("high priority waiter did not join")
		}
		time.Sleep(time.Millisecond)
	}
	allowOnce.Do(func() { close(allowQueue) })
	deadline = time.Now().Add(time.Second)
	for limiter.Stats().QueuedHigh != 1 {
		if time.Now().After(deadline) {
			t.Fatalf("queued task was not promoted: %+v", limiter.Stats())
		}
		time.Sleep(time.Millisecond)
	}
	releaseOnce.Do(func() { close(blockerRelease) })
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("upstream calls=%d, want 1", got)
	}
}

func TestHighPriorityJoinDoesNotRestartRunningRequest(t *testing.T) {
	sf := NewSingleflight[string]()
	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	var calls atomic.Int64
	fn := func(context.Context) (string, error) {
		if calls.Add(1) == 1 {
			close(started)
		}
		<-release
		return "ok", nil
	}
	results := make(chan error, 2)
	go func() { _, _, err := sf.DoPriority(t.Context(), "key", PriorityLow, fn); results <- err }()
	<-started
	go func() { _, _, err := sf.DoPriority(t.Context(), "key", PriorityHigh, fn); results <- err }()
	deadline := time.Now().Add(time.Second)
	for {
		sf.mu.Lock()
		call := sf.inflight["key"]
		joined := call != nil && call.waiters == 2
		sf.mu.Unlock()
		if joined {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("high priority waiter did not join")
		}
		time.Sleep(time.Millisecond)
	}
	releaseOnce.Do(func() { close(release) })
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("running task started %d times", got)
	}
}
