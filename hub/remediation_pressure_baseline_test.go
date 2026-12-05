package hub

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// historyPressureUpstream counts concurrent history calls so a burst can be
// checked against the scheduler's concurrency and class limits.
type historyPressureUpstream struct {
	stubSubUpstream
	inFlight    atomic.Int32
	maxInFlight atomic.Int32
	calls       atomic.Int32
	delay       time.Duration
}

func (u *historyPressureUpstream) historyCall() ([]NormalizedCandlestick, error) {
	cur := u.inFlight.Add(1)
	defer u.inFlight.Add(-1)
	for {
		observed := u.maxInFlight.Load()
		if cur <= observed || u.maxInFlight.CompareAndSwap(observed, cur) {
			break
		}
	}
	u.calls.Add(1)
	if u.delay > 0 {
		time.Sleep(u.delay)
	}
	return []NormalizedCandlestick{{Time: 1796308200, Session: TradeSessionIntraday, Close: 45, Volume: 1}}, nil
}

func (u *historyPressureUpstream) HistoryCandlesticksByDate(context.Context, string, PeriodKey, AdjustMode, string, string, SessionMode) ([]NormalizedCandlestick, error) {
	return u.historyCall()
}

func (u *historyPressureUpstream) HistoryCandlesticksByOffset(context.Context, string, PeriodKey, AdjustMode, bool, string, int, SessionMode) ([]NormalizedCandlestick, error) {
	return u.historyCall()
}

// T12/T14 baseline: a 20-client history burst must stay inside the wire budget
// (per-class concurrency, queue bounds), finish every request, and leave no
// queue or in-flight residue behind. Numbers are logged, not asserted as a
// performance gate: no production thresholds have been frozen with MDS.
func TestPressureHistoryBurstStaysWithinBudget(t *testing.T) {
	const (
		clients        = 20
		pagesPerClient = 2
	)
	up := &historyPressureUpstream{delay: 2 * time.Millisecond}
	cfg := makeTestConfig("secret-hub-token")
	cfg.RatePerSec = 200
	cfg.RateBurst = 50
	cfg.MaxConcurrent = 4
	cfg.MaxQueue = 100
	gw := NewMarketGateway(MarketGatewayOptions{Upstream: up, Config: cfg})
	defer gw.Close()

	var wg sync.WaitGroup
	var failures atomic.Int32
	start := time.Now()
	for client := range clients {
		wg.Add(1)
		go func(client int) {
			defer wg.Done()
			for page := range pagesPerClient {
				symbol := fmt.Sprintf("SYM%d.US", client*pagesPerClient+page)
				if _, _, err := gw.GetHistoryCandlesticks(t.Context(), HistoryKlineOptions{
					Symbol: symbol, Period: Period1m, Adjust: AdjustNone, Session: SessionIntraday,
					Mode: "date", Start: "2026-12-03", End: "2026-12-03", Count: 200,
				}); err != nil {
					failures.Add(1)
				}
			}
		}(client)
	}
	wg.Wait()
	elapsed := time.Since(start)

	if got := failures.Load(); got != 0 {
		t.Fatalf("%d of %d history requests failed", got, clients*pagesPerClient)
	}
	if got := up.calls.Load(); got != clients*pagesPerClient {
		t.Fatalf("upstream calls = %d, want %d (each logical page once)", got, clients*pagesPerClient)
	}
	if got := up.maxInFlight.Load(); got > int32(cfg.MaxConcurrent) {
		t.Fatalf("max concurrent upstream calls = %d, exceeds MaxConcurrent %d", got, cfg.MaxConcurrent)
	}
	stats := gw.Limiter.Stats()
	if stats.InFlight != 0 || stats.QueuedHigh != 0 || stats.QueuedLow != 0 || stats.HistoryInFlight != 0 {
		t.Fatalf("limiter did not drain: %+v", stats)
	}
	if stats.TotalRateLimited != 0 || stats.BackoffUntil != 0 {
		t.Fatalf("burst hit rate limiting: %+v", stats)
	}
	// Wire tokens are charged inside LongbridgeUpstream.wsDo, which this stub does
	// not implement; token accounting is covered by the wsDo-level tests. What this
	// baseline asserts is the scheduler side: class concurrency, queue bound, drain.
	if stats.HistoryConcurrency != 1 {
		t.Fatalf("history concurrency = %d, want the DESIGN default 1", stats.HistoryConcurrency)
	}
	t.Logf("pressure: %d pages in %v, upstream max concurrent=%d, historyWaitTotal=%dms, historyWaitMax=%dms",
		clients*pagesPerClient, elapsed, up.maxInFlight.Load(), stats.HighWaitMsTotal, stats.HighWaitMsMax)
}

// A live request must still be served while the history burst saturates its own
// class budget (J19's "control plane remains executable" claim).
func TestPressureHistoryBurstKeepsLiveTrafficServed(t *testing.T) {
	up := &historyPressureUpstream{delay: 5 * time.Millisecond}
	cfg := makeTestConfig("secret-hub-token")
	cfg.RatePerSec = 200
	cfg.RateBurst = 50
	cfg.MaxConcurrent = 2
	cfg.MaxQueue = 100
	gw := NewMarketGateway(MarketGatewayOptions{Upstream: up, Config: cfg})
	defer gw.Close()

	release := make(chan struct{})
	var wg sync.WaitGroup
	for i := range 10 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-release
			_, _, _ = gw.GetHistoryCandlesticks(t.Context(), HistoryKlineOptions{
				Symbol: fmt.Sprintf("SYM%d.US", i), Period: Period1m, Adjust: AdjustNone, Session: SessionIntraday,
				Mode: "date", Start: "2026-12-03", End: "2026-12-03", Count: 200,
			})
		}(i)
	}
	close(release)
	waitForQueueLen(t, gw.Limiter, func(stats RateLimiterStats) int { return stats.QueuedHigh + stats.QueuedLow })

	// A quote request is not history-labelled, so it may use the remaining slot.
	start := time.Now()
	if _, err := gw.GetQuotes(t.Context(), []string{"SOXL.US"}, PriorityHigh); err != nil {
		t.Fatalf("live quote during history burst: %v", err)
	}
	if waited := time.Since(start); waited > 2*time.Second {
		t.Fatalf("live quote waited %v behind the history burst", waited)
	}
	wg.Wait()
	if stats := gw.Limiter.Stats(); stats.InFlight != 0 || stats.QueuedLow != 0 || stats.QueuedHigh != 0 {
		t.Fatalf("limiter did not drain after the burst: %+v", stats)
	}
}
