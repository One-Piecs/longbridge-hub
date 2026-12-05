package hub

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// H14: "deferred low priority" has to be a measured number, not a claim. Wait
// time is the gap between admission and dispatch, reported per class so a queue
// that starves low priority work is visible in health.
func TestRateLimiterRecordsDispatchWaitPerClass(t *testing.T) {
	var clock atomic.Int64
	clock.Store(10_000)
	limiter := NewPriorityRateLimiter(RateLimiterOptions{
		RatePerSec:    100,
		Burst:         10,
		MaxConcurrent: 1,
		MaxQueueSize:  10,
		Now:           func() time.Time { return time.UnixMilli(clock.Load()) },
	})
	defer limiter.Close()

	gate := make(chan struct{})
	holderStarted := make(chan struct{})
	holderDone := make(chan struct{})
	go func() {
		defer close(holderDone)
		if _, err := limiter.Do(t.Context(), PriorityHigh, "holder", func(context.Context) (any, error) {
			close(holderStarted)
			<-gate
			return "ok", nil
		}); err != nil {
			t.Errorf("holder: %v", err)
		}
	}()
	<-holderStarted

	lowDone := make(chan struct{})
	go func() {
		defer close(lowDone)
		if _, err := limiter.Do(t.Context(), PriorityLow, "deferred", func(context.Context) (any, error) {
			return "ok", nil
		}); err != nil {
			t.Errorf("low task: %v", err)
		}
	}()
	waitForQueueLen(t, limiter, func(stats RateLimiterStats) int { return stats.QueuedLow })

	clock.Add(100)
	highDone := make(chan struct{})
	go func() {
		defer close(highDone)
		if _, err := limiter.Do(t.Context(), PriorityHigh, "urgent", func(context.Context) (any, error) {
			return "ok", nil
		}); err != nil {
			t.Errorf("high task: %v", err)
		}
	}()
	waitForQueueLen(t, limiter, func(stats RateLimiterStats) int { return stats.QueuedHigh })

	clock.Add(200)
	close(gate)
	<-holderDone
	<-lowDone
	<-highDone

	stats := limiter.Stats()
	if stats.LowWaitMsTotal < 300 || stats.LowWaitMsMax < 300 {
		t.Fatalf("low wait = total %d max %d, want >= 300", stats.LowWaitMsTotal, stats.LowWaitMsMax)
	}
	if stats.HighWaitMsTotal < 200 || stats.HighWaitMsMax < 200 {
		t.Fatalf("high wait = total %d max %d, want >= 200", stats.HighWaitMsTotal, stats.HighWaitMsMax)
	}
	if stats.HighWaitMsTotal >= stats.LowWaitMsTotal {
		t.Fatalf("high wait total %d must stay below low wait total %d (the holder never waited)",
			stats.HighWaitMsTotal, stats.LowWaitMsTotal)
	}
}

func waitForQueueLen(t *testing.T, limiter *PriorityRateLimiter, read func(RateLimiterStats) int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if read(limiter.Stats()) > 0 {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("task never reached the queue")
}
