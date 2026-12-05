package hub

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// H12/H14: history work needs its own concurrency cap (DESIGN §6 defaults it to
// one). Otherwise a history burst occupies every wire slot and live traffic
// queues behind it.
func TestHistoryConcurrencyDefaultsToOne(t *testing.T) {
	limiter := NewPriorityRateLimiter(RateLimiterOptions{
		RatePerSec:    1000,
		Burst:         20,
		MaxConcurrent: 3,
		MaxQueueSize:  50,
	})
	defer limiter.Close()

	if got := limiter.Stats().HistoryConcurrency; got != 1 {
		t.Fatalf("default history concurrency = %d, want 1", got)
	}

	release := make(chan struct{})
	started := make(chan struct{}, 8)
	var runningHistory, maxHistory atomic.Int32
	historyTask := func() func(context.Context) (any, error) {
		return func(context.Context) (any, error) {
			cur := runningHistory.Add(1)
			for {
				observed := maxHistory.Load()
				if cur <= observed || maxHistory.CompareAndSwap(observed, cur) {
					break
				}
			}
			started <- struct{}{}
			<-release
			runningHistory.Add(-1)
			return "ok", nil
		}
	}

	var done atomic.Int32
	for range 4 {
		go func() {
			_, _ = limiter.Do(t.Context(), PriorityLow, "history_candlesticks", historyTask())
			done.Add(1)
		}()
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("no history task started")
	}
	waitForQueueLen(t, limiter, func(stats RateLimiterStats) int { return stats.QueuedLow })

	// A live request must still get a slot while the history burst is queued.
	liveDone := make(chan error, 1)
	go func() {
		_, err := limiter.Do(t.Context(), PriorityHigh, "trades", func(context.Context) (any, error) { return "ok", nil })
		liveDone <- err
	}()
	select {
	case err := <-liveDone:
		if err != nil {
			t.Fatalf("live request: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("live request starved behind the history burst")
	}

	stats := limiter.Stats()
	if stats.HistoryInFlight != 1 {
		t.Fatalf("historyInFlight = %d, want 1 while the cap is one", stats.HistoryInFlight)
	}

	close(release)
	deadline := time.Now().Add(5 * time.Second)
	for done.Load() != 4 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if done.Load() != 4 {
		t.Fatalf("history tasks completed = %d, want 4", done.Load())
	}
	if got := maxHistory.Load(); got != 1 {
		t.Fatalf("max concurrent history tasks = %d, want 1", got)
	}

	final := limiter.Stats()
	if final.InFlight != 0 || final.HistoryInFlight != 0 || final.QueuedHigh != 0 || final.QueuedLow != 0 {
		t.Fatalf("limiter did not drain: %+v", final)
	}
}

// A history task blocked by its class cap must not stop an admissible task
// behind it in the same queue from running.
func TestHistoryCapDoesNotHeadBlockQueue(t *testing.T) {
	limiter := NewPriorityRateLimiter(RateLimiterOptions{
		RatePerSec:         1000,
		Burst:              20,
		MaxConcurrent:      2,
		MaxQueueSize:       50,
		HistoryConcurrency: 1,
	})
	defer limiter.Close()

	release := make(chan struct{})
	firstStarted := make(chan struct{})
	go func() {
		_, _ = limiter.Do(t.Context(), PriorityHigh, "history_candlesticks", func(context.Context) (any, error) {
			close(firstStarted)
			<-release
			return "ok", nil
		})
	}()
	<-firstStarted

	// Queued history work is second in line and blocked by the cap.
	blockedDone := make(chan struct{})
	go func() {
		defer close(blockedDone)
		_, _ = limiter.Do(t.Context(), PriorityHigh, "history_candlesticks", func(context.Context) (any, error) { return "ok", nil })
	}()
	waitForQueueLen(t, limiter, func(stats RateLimiterStats) int { return stats.QueuedHigh })

	// A non-history task queued behind it must not wait for the history cap.
	liveDone := make(chan error, 1)
	go func() {
		_, err := limiter.Do(t.Context(), PriorityHigh, "intraday", func(context.Context) (any, error) { return "ok", nil })
		liveDone <- err
	}()
	select {
	case err := <-liveDone:
		if err != nil {
			t.Fatalf("live task: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("live task was head-blocked by an inadmissible history task")
	}
	select {
	case <-blockedDone:
		t.Fatal("second history task ran past the class cap")
	default:
	}

	close(release)
	select {
	case <-blockedDone:
	case <-time.After(2 * time.Second):
		t.Fatal("history task never ran after the slot freed")
	}
}

// The cap is configurable so a deployment can raise it once the vendor quota is
// actually probed.
func TestHistoryConcurrencyOverride(t *testing.T) {
	limiter := NewPriorityRateLimiter(RateLimiterOptions{
		RatePerSec:         1000,
		Burst:              20,
		MaxConcurrent:      4,
		MaxQueueSize:       50,
		HistoryConcurrency: 2,
	})
	defer limiter.Close()
	if got := limiter.Stats().HistoryConcurrency; got != 2 {
		t.Fatalf("history concurrency = %d, want 2", got)
	}

	release := make(chan struct{})
	started := make(chan struct{}, 4)
	for range 2 {
		go func() {
			_, _ = limiter.Do(t.Context(), PriorityLow, "history_candlesticks", func(context.Context) (any, error) {
				started <- struct{}{}
				<-release
				return "ok", nil
			})
		}()
	}
	for range 2 {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("raised cap did not admit two concurrent history tasks")
		}
	}
	if got := limiter.Stats().HistoryInFlight; got != 2 {
		t.Fatalf("historyInFlight = %d, want 2", got)
	}
	close(release)
}

// The cap is deployment-tunable, and the default stays at the DESIGN value so an
// unset environment cannot silently let history drain the wire budget.
func TestLoadConfigHistoryConcurrency(t *testing.T) {
	cfg, err := LoadConfig(func(string) string { return "" })
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.HistoryConcurrency != 1 {
		t.Fatalf("default HistoryConcurrency = %d, want 1", cfg.HistoryConcurrency)
	}

	cfg, err = LoadConfig(func(k string) string {
		if k == "LB_HUB_HISTORY_CONCURRENCY" {
			return "3"
		}
		return ""
	})
	if err != nil {
		t.Fatalf("LoadConfig with override: %v", err)
	}
	if cfg.HistoryConcurrency != 3 {
		t.Fatalf("HistoryConcurrency = %d, want 3", cfg.HistoryConcurrency)
	}
	if _, err := LoadConfig(func(k string) string {
		if k == "LB_HUB_HISTORY_CONCURRENCY" {
			return "11"
		}
		return ""
	}); err == nil {
		t.Fatal("out-of-range LB_HUB_HISTORY_CONCURRENCY was accepted")
	}
}
