package hub

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type orderingTestUpstream struct {
	stubSubUpstream

	opMu sync.Mutex
	ops  []string

	onSubscribe         func(ctx context.Context, symbols []string, channels []SubscribeChannel) error
	onUnsubscribe       func(ctx context.Context, symbols []string, channels []SubscribeChannel) error
	onSubscribeCandle   func(ctx context.Context, symbol string, period PeriodKey, session SessionMode) ([]NormalizedCandlestick, error)
	onUnsubscribeCandle func(ctx context.Context, symbol string, period PeriodKey) error
}

func (u *orderingTestUpstream) recordOp(op string) {
	u.opMu.Lock()
	u.ops = append(u.ops, op)
	u.opMu.Unlock()
}

func (u *orderingTestUpstream) recordedOps() []string {
	u.opMu.Lock()
	defer u.opMu.Unlock()
	return slices.Clone(u.ops)
}

func joinChannels(channels []SubscribeChannel) string {
	parts := make([]string, len(channels))
	for i, ch := range channels {
		parts[i] = string(ch)
	}
	return strings.Join(parts, ",")
}

func (u *orderingTestUpstream) Subscribe(ctx context.Context, symbols []string, channels []SubscribeChannel) error {
	u.recordOp("sub:" + strings.Join(symbols, ",") + ":" + joinChannels(channels))
	if u.onSubscribe != nil {
		if err := u.onSubscribe(ctx, symbols, channels); err != nil {
			return err
		}
	}
	return u.stubSubUpstream.Subscribe(ctx, symbols, channels)
}

func (u *orderingTestUpstream) Unsubscribe(ctx context.Context, symbols []string, channels []SubscribeChannel) error {
	u.recordOp("unsub:" + strings.Join(symbols, ",") + ":" + joinChannels(channels))
	if u.onUnsubscribe != nil {
		if err := u.onUnsubscribe(ctx, symbols, channels); err != nil {
			return err
		}
	}
	return u.stubSubUpstream.Unsubscribe(ctx, symbols, channels)
}

func (u *orderingTestUpstream) SubscribeCandlesticks(ctx context.Context, symbol string, period PeriodKey, session SessionMode) ([]NormalizedCandlestick, error) {
	u.recordOp("sub_candle:" + symbol + ":" + string(period) + ":" + string(session))
	if u.onSubscribeCandle != nil {
		bars, err := u.onSubscribeCandle(ctx, symbol, period, session)
		if err != nil {
			return nil, err
		}
		if bars != nil {
			u.mu.Lock()
			u.subCandleCalls++
			u.mu.Unlock()
			return bars, nil
		}
	}
	return u.stubSubUpstream.SubscribeCandlesticks(ctx, symbol, period, session)
}

func (u *orderingTestUpstream) UnsubscribeCandlesticks(ctx context.Context, symbol string, period PeriodKey) error {
	u.recordOp("unsub_candle:" + symbol + ":" + string(period))
	if u.onUnsubscribeCandle != nil {
		if err := u.onUnsubscribeCandle(ctx, symbol, period); err != nil {
			return err
		}
	}
	return u.stubSubUpstream.UnsubscribeCandlesticks(ctx, symbol, period)
}

func newTestLimiter() *PriorityRateLimiter {
	return NewPriorityRateLimiter(RateLimiterOptions{
		RatePerSec:    1000,
		Burst:         50,
		MaxConcurrent: 4,
		MaxQueueSize:  50,
	})
}

func TestCanceledStartedSubscribeKeepsSymbolOrder(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	var calls atomic.Int32
	up := &orderingTestUpstream{
		onSubscribe: func(ctx context.Context, symbols []string, _ []SubscribeChannel) error {
			if len(symbols) == 1 && symbols[0] == "AAPL.US" && calls.Add(1) == 1 {
				started <- struct{}{}
				<-release
				return ctx.Err()
			}
			return nil
		},
	}
	limiter := newTestLimiter()
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
	defer h.Close()

	first := h.RegisterClient(newFakeSocket())
	ctx, cancel := context.WithCancel(t.Context())
	req := []byte(`{"action":"subscribe","symbols":["AAPL.US"],"channels":["quote"]}`)
	firstDone := make(chan struct{})
	go func() {
		h.HandleClientMessage(ctx, first, req)
		close(firstDone)
	}()

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("first upstream call did not start")
	}
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()

	cancel()
	second := h.RegisterClient(newFakeSocket())
	secondDone := make(chan struct{})
	go func() {
		h.HandleClientMessage(t.Context(), second, req)
		close(secondDone)
	}()

	canceled, stop := context.WithCancel(t.Context())
	stop()
	canceledDone := make(chan struct{})
	go func() {
		h.HandleClientMessage(canceled, h.RegisterClient(newFakeSocket()), req)
		close(canceledDone)
	}()

	otherDone := make(chan struct{})
	go func() {
		h.HandleClientMessage(t.Context(), h.RegisterClient(newFakeSocket()), []byte(`{"action":"subscribe","symbols":["MSFT.US"],"channels":["quote"]}`))
		close(otherDone)
	}()

	for name, done := range map[string]<-chan struct{}{"canceled waiter": canceledDone, "other symbol": otherDone} {
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatalf("%s blocked", name)
		}
	}
	select {
	case <-secondDone:
		t.Fatal("same symbol passed unfinished upstream call")
	case <-time.After(25 * time.Millisecond):
	}

	close(release)
	for name, done := range map[string]<-chan struct{}{"first": firstDone, "second": secondDone} {
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatalf("%s call did not finish", name)
		}
	}

	h.mu.Lock()
	entry := h.marketSubs["AAPL.US:quote"]
	h.mu.Unlock()
	if entry == nil || entry.refCount != 1 {
		t.Fatalf("subscription after retry = %+v", entry)
	}
}

func TestCanceledStartedSubscribeSuccessRollsBackBeforeNext(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	unsubStarted := make(chan struct{})
	unsubRelease := make(chan struct{})
	var subCalls atomic.Int32

	up := &orderingTestUpstream{
		onSubscribe: func(context.Context, []string, []SubscribeChannel) error {
			if subCalls.Add(1) == 1 {
				close(started)
				<-release
			}
			return nil // Upstream succeeds even after caller context canceled.
		},
		onUnsubscribe: func(context.Context, []string, []SubscribeChannel) error {
			close(unsubStarted)
			<-unsubRelease
			return nil
		},
	}

	limiter := newTestLimiter()
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
	defer h.Close()

	c1 := h.RegisterClient(newFakeSocket())
	ctx, cancel := context.WithCancel(t.Context())
	req := []byte(`{"action":"subscribe","symbols":["AAPL.US"],"channels":["quote"]}`)
	firstDone := make(chan struct{})
	go func() {
		h.HandleClientMessage(ctx, c1, req)
		close(firstDone)
	}()

	<-started
	cancel()

	c2 := h.RegisterClient(newFakeSocket())
	secondDone := make(chan struct{})
	go func() {
		h.HandleClientMessage(t.Context(), c2, req)
		close(secondDone)
	}()

	close(release)
	select {
	case <-unsubStarted:
	case <-time.After(time.Second):
		t.Fatal("rollback unsubscribe did not start")
	}
	select {
	case <-secondDone:
		t.Fatal("second subscribe completed before rollback unsubscribe")
	case <-time.After(25 * time.Millisecond):
	}
	if ops := up.recordedOps(); len(ops) != 2 || ops[0] != "sub:AAPL.US:quote" || ops[1] != "unsub:AAPL.US:quote" {
		t.Fatalf("ops before unsubRelease = %v", ops)
	}

	close(unsubRelease)
	for name, done := range map[string]<-chan struct{}{"first": firstDone, "second": secondDone} {
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatalf("%s did not finish", name)
		}
	}

	wantOps := []string{"sub:AAPL.US:quote", "unsub:AAPL.US:quote", "sub:AAPL.US:quote"}
	if ops := up.recordedOps(); !slices.Equal(ops, wantOps) {
		t.Fatalf("ops = %v, want %v", ops, wantOps)
	}
	h.mu.Lock()
	entry := h.marketSubs["AAPL.US:quote"]
	h.mu.Unlock()
	if entry == nil || entry.refCount != 1 {
		t.Fatalf("entry = %+v, want refCount=1", entry)
	}
}

func TestCanceledStartedCandlestickSuccessAndUpgradeRollback(t *testing.T) {
	t.Run("brand new cancel after success rolls back before next", func(t *testing.T) {
		started := make(chan struct{})
		release := make(chan struct{})
		unsubStarted := make(chan struct{})
		unsubRelease := make(chan struct{})
		var subCalls atomic.Int32

		up := &orderingTestUpstream{
			onSubscribeCandle: func(context.Context, string, PeriodKey, SessionMode) ([]NormalizedCandlestick, error) {
				if subCalls.Add(1) == 1 {
					close(started)
					<-release
				}
				return nil, nil
			},
			onUnsubscribeCandle: func(context.Context, string, PeriodKey) error {
				close(unsubStarted)
				<-unsubRelease
				return nil
			},
		}
		limiter := newTestLimiter()
		defer limiter.Close()
		h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
		defer h.Close()

		c1 := h.RegisterClient(newFakeSocket())
		ctx, cancel := context.WithCancel(t.Context())
		req := []byte(`{"action":"subscribe_candlesticks","symbol":"AAPL.US","period":"1m","session":"all"}`)
		firstDone := make(chan struct{})
		go func() {
			h.HandleClientMessage(ctx, c1, req)
			close(firstDone)
		}()

		<-started
		cancel()

		c2 := h.RegisterClient(newFakeSocket())
		secondDone := make(chan struct{})
		go func() {
			h.HandleClientMessage(t.Context(), c2, req)
			close(secondDone)
		}()

		close(release)
		select {
		case <-unsubStarted:
		case <-time.After(time.Second):
			t.Fatal("rollback UnsubscribeCandlesticks did not start")
		}
		select {
		case <-secondDone:
			t.Fatal("second candlestick subscribe completed before rollback")
		case <-time.After(25 * time.Millisecond):
		}

		close(unsubRelease)
		<-firstDone
		<-secondDone

		wantOps := []string{
			"sub_candle:AAPL.US:1m:all",
			"unsub_candle:AAPL.US:1m",
			"sub_candle:AAPL.US:1m:all",
		}
		if ops := up.recordedOps(); !slices.Equal(ops, wantOps) {
			t.Fatalf("ops = %v, want %v", ops, wantOps)
		}
		h.mu.Lock()
		entry := h.candleSubs["AAPL.US:1m"]
		h.mu.Unlock()
		if entry == nil || entry.refCount != 1 {
			t.Fatalf("candle entry = %+v, want refCount=1", entry)
		}
	})

	t.Run("upgrade regular to all cancel after success restores regular", func(t *testing.T) {
		started := make(chan struct{})
		release := make(chan struct{})
		restoreStarted := make(chan struct{})
		restoreRelease := make(chan struct{})
		var subCalls atomic.Int32

		up := &orderingTestUpstream{
			onSubscribeCandle: func(_ context.Context, _ string, _ PeriodKey, session SessionMode) ([]NormalizedCandlestick, error) {
				n := subCalls.Add(1)
				switch n {
				case 2: // upgrade to all
					close(started)
					<-release
				case 3: // rollback back to regular
					close(restoreStarted)
					<-restoreRelease
				}
				return nil, nil
			},
		}
		limiter := newTestLimiter()
		defer limiter.Close()
		h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
		defer h.Close()

		c1 := h.RegisterClient(newFakeSocket())
		h.HandleClientMessage(t.Context(), c1, []byte(`{"action":"subscribe_candlesticks","symbol":"AAPL.US","period":"1m","session":"intraday"}`))

		c2 := h.RegisterClient(newFakeSocket())
		ctx, cancel := context.WithCancel(t.Context())
		upgradeDone := make(chan struct{})
		go func() {
			h.HandleClientMessage(ctx, c2, []byte(`{"action":"subscribe_candlesticks","symbol":"AAPL.US","period":"1m","session":"all"}`))
			close(upgradeDone)
		}()

		<-started
		cancel()

		c3 := h.RegisterClient(newFakeSocket())
		c3Done := make(chan struct{})
		go func() {
			h.HandleClientMessage(t.Context(), c3, []byte(`{"action":"subscribe_candlesticks","symbol":"AAPL.US","period":"1m","session":"intraday"}`))
			close(c3Done)
		}()

		close(release)
		select {
		case <-restoreStarted:
		case <-time.After(time.Second):
			t.Fatal("rollback restore to regular did not start")
		}
		select {
		case <-c3Done:
			t.Fatal("third client passed unfinished upgrade rollback")
		case <-time.After(25 * time.Millisecond):
		}

		close(restoreRelease)
		<-upgradeDone
		<-c3Done

		wantOps := []string{
			"sub_candle:AAPL.US:1m:intraday",
			"sub_candle:AAPL.US:1m:all",
			"sub_candle:AAPL.US:1m:intraday",
		}
		if ops := up.recordedOps(); !slices.Equal(ops, wantOps) {
			t.Fatalf("ops = %v, want %v", ops, wantOps)
		}
		h.mu.Lock()
		entry := h.candleSubs["AAPL.US:1m"]
		h.mu.Unlock()
		if entry == nil || entry.session != SessionIntraday || entry.refCount != 2 {
			t.Fatalf("candle entry = %+v, want regular refCount=2", entry)
		}
	})

	t.Run("upgrade failure when prior client unsubscribes mid-flight cleans up and unsubscribes", func(t *testing.T) {
		started := make(chan struct{})
		release := make(chan struct{})
		var subCalls atomic.Int32

		up := &orderingTestUpstream{
			onSubscribeCandle: func(context.Context, string, PeriodKey, SessionMode) ([]NormalizedCandlestick, error) {
				if subCalls.Add(1) == 2 {
					close(started)
					<-release
					return nil, errors.New("upgrade failed")
				}
				return nil, nil
			},
		}
		limiter := newTestLimiter()
		defer limiter.Close()
		h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter, UnsubGrace: 0})
		defer h.Close()

		c1 := h.RegisterClient(newFakeSocket())
		h.HandleClientMessage(t.Context(), c1, []byte(`{"action":"subscribe_candlesticks","symbol":"AAPL.US","period":"1m","session":"intraday"}`))

		c2 := h.RegisterClient(newFakeSocket())
		upgradeDone := make(chan struct{})
		go func() {
			h.HandleClientMessage(t.Context(), c2, []byte(`{"action":"subscribe_candlesticks","symbol":"AAPL.US","period":"1m","session":"all"}`))
			close(upgradeDone)
		}()

		<-started
		h.HandleClientMessage(t.Context(), c1, []byte(`{"action":"unsubscribe_candlesticks","symbol":"AAPL.US","period":"1m"}`))
		close(release)
		<-upgradeDone

		h.mu.Lock()
		sub := h.candleSubs["AAPL.US:1m"]
		live := h.liveCandles["AAPL.US:1m"]
		h.mu.Unlock()
		if sub != nil || live != nil {
			t.Fatalf("leaked candle state: sub=%+v live=%+v", sub, live)
		}
		up.mu.Lock()
		unsubCalls := up.unsubCandleCalls
		up.mu.Unlock()
		if unsubCalls != 1 {
			t.Fatalf("unsubCandleCalls = %d, want 1", unsubCalls)
		}
	})
}

func TestRollbackDoesNotHangWhenUpstreamUnsubscribeFails(t *testing.T) {
	t.Run("non-retryable error exits immediately without retry", func(t *testing.T) {
		started := make(chan struct{})
		release := make(chan struct{})
		var unsubAttempts atomic.Int32

		up := &orderingTestUpstream{
			onSubscribe: func(context.Context, []string, []SubscribeChannel) error {
				select {
				case <-started:
				default:
					close(started)
					<-release
				}
				return nil
			},
			onUnsubscribe: func(context.Context, []string, []SubscribeChannel) error {
				unsubAttempts.Add(1)
				return NewHubError(503, "UPSTREAM_UNAVAILABLE", "down")
			},
		}
		limiter := newTestLimiter()
		defer limiter.Close()
		h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
		defer h.Close()

		c1 := h.RegisterClient(newFakeSocket())
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			h.HandleClientMessage(ctx, c1, []byte(`{"action":"subscribe","symbols":["AAPL.US"],"channels":["quote"]}`))
			close(done)
		}()

		<-started
		cancel()
		close(release)

		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("rollback hung on permanent upstream error")
		}
		if got := unsubAttempts.Load(); got != 1 {
			t.Fatalf("unsubAttempts = %d, want 1", got)
		}
		if h.Stats().MarketSubscriptions != 0 {
			t.Fatalf("MarketSubscriptions = %d, want 0", h.Stats().MarketSubscriptions)
		}

		// Lane must be released so a subsequent subscribe succeeds.
		c2 := h.RegisterClient(newFakeSocket())
		nextDone := make(chan struct{})
		go func() {
			h.HandleClientMessage(t.Context(), c2, []byte(`{"action":"subscribe","symbols":["AAPL.US"],"channels":["quote"]}`))
			close(nextDone)
		}()
		select {
		case <-nextDone:
		case <-time.After(time.Second):
			t.Fatal("symbol lane remained blocked after failed rollback")
		}
		if h.Stats().MarketSubscriptions != 1 {
			t.Fatalf("MarketSubscriptions after retry = %d, want 1", h.Stats().MarketSubscriptions)
		}
	})
}

func TestRollbackRetryableQueueFullBounded(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var unsubAttempts atomic.Int32

	up := &orderingTestUpstream{
		onSubscribe: func(context.Context, []string, []SubscribeChannel) error {
			select {
			case <-started:
			default:
				close(started)
				<-release
			}
			return nil
		},
		onUnsubscribe: func(context.Context, []string, []SubscribeChannel) error {
			unsubAttempts.Add(1)
			return NewHubError(429, "HUB_QUEUE_FULL", "queue full")
		},
	}
	limiter := newTestLimiter()
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
	defer h.Close()

	c1 := h.RegisterClient(newFakeSocket())
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		h.HandleClientMessage(ctx, c1, []byte(`{"action":"subscribe","symbols":["AAPL.US"],"channels":["quote"]}`))
		close(done)
	}()

	<-started
	cancel()
	close(release)

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("rollback did not finish within bounded retry window")
	}
	if got := unsubAttempts.Load(); got != 3 {
		t.Fatalf("unsubAttempts = %d, want 3", got)
	}
}

func TestConcurrentUnsubscribeDuringFailedMultiChannelSubscribeDoesNotLeakRefCount(t *testing.T) {
	depthStarted := make(chan struct{})
	depthRelease := make(chan struct{})

	up := &orderingTestUpstream{
		onSubscribe: func(_ context.Context, _ []string, channels []SubscribeChannel) error {
			if channels[0] == ChannelDepth {
				close(depthStarted)
				<-depthRelease
				return errors.New("depth subscribe failed")
			}
			return nil
		},
	}
	limiter := newTestLimiter()
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter, UnsubGrace: 0})
	defer h.Close()

	c1 := h.RegisterClient(newFakeSocket())
	h.HandleClientMessage(t.Context(), c1, []byte(`{"action":"subscribe","symbols":["AAPL.US"],"channels":["quote"]}`))

	c2 := h.RegisterClient(newFakeSocket())
	c2Done := make(chan struct{})
	go func() {
		h.HandleClientMessage(t.Context(), c2, []byte(`{"action":"subscribe","symbols":["AAPL.US"],"channels":["quote","depth"]}`))
		close(c2Done)
	}()

	<-depthStarted
	h.HandleClientMessage(t.Context(), c1, []byte(`{"action":"unsubscribe","symbols":["AAPL.US"],"channels":["quote"]}`))
	close(depthRelease)
	<-c2Done

	deadline := time.Now().Add(time.Second)
	for {
		up.mu.Lock()
		unsubCalls := up.unsubscribeCalls
		up.mu.Unlock()
		stats := h.Stats()
		if unsubCalls >= 1 && stats.MarketSubscriptions == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("refCount leaked: stats=%+v unsubCalls=%d", stats, unsubCalls)
		}
		time.Sleep(time.Millisecond)
	}
	if ops := up.recordedOps(); !slices.Contains(ops, "unsub:AAPL.US:quote") {
		t.Fatalf("expected quote unsubscribe, ops=%v", ops)
	}
}

func TestRemoveClientWhileWaitingForSymbolLaneDoesNotLeakSubscription(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var subCalls atomic.Int32

	up := &orderingTestUpstream{
		onSubscribe: func(context.Context, []string, []SubscribeChannel) error {
			if subCalls.Add(1) == 1 {
				close(started)
				<-release
				return errors.New("first failed")
			}
			return nil
		},
	}
	limiter := newTestLimiter()
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
	defer h.Close()

	c1 := h.RegisterClient(newFakeSocket())
	c1Done := make(chan struct{})
	go func() {
		h.HandleClientMessage(t.Context(), c1, []byte(`{"action":"subscribe","symbols":["AAPL.US"],"channels":["quote"]}`))
		close(c1Done)
	}()

	<-started

	c2 := h.RegisterClient(newFakeSocket())
	c2Done := make(chan struct{})
	go func() {
		h.HandleClientMessage(t.Context(), c2, []byte(`{"action":"subscribe","symbols":["AAPL.US"],"channels":["quote"]}`))
		close(c2Done)
	}()

	time.Sleep(20 * time.Millisecond)
	h.RemoveClient(c2)
	close(release)

	<-c1Done
	<-c2Done

	if stats := h.Stats(); stats.MarketSubscriptions != 0 {
		t.Fatalf("MarketSubscriptions = %d, want 0", stats.MarketSubscriptions)
	}
	if got := subCalls.Load(); got != 1 {
		t.Fatalf("subCalls = %d, want 1 (removed waiter must not subscribe)", got)
	}
}

func TestZeroGraceUnsubscribeOrdersSynchronouslyBeforeResubscribe(t *testing.T) {
	unsubStarted := make(chan struct{})
	unsubRelease := make(chan struct{})

	up := &orderingTestUpstream{
		onUnsubscribe: func(context.Context, []string, []SubscribeChannel) error {
			close(unsubStarted)
			<-unsubRelease
			return nil
		},
	}
	limiter := newTestLimiter()
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter, UnsubGrace: 0})
	defer h.Close()

	c1 := h.RegisterClient(newFakeSocket())
	h.HandleClientMessage(t.Context(), c1, []byte(`{"action":"subscribe","symbols":["AAPL.US"],"channels":["quote"]}`))
	h.RemoveClient(c1)

	// Immediately issue resubscribe after RemoveClient returns (zero sleep).
	c2 := h.RegisterClient(newFakeSocket())
	resubDone := make(chan struct{})
	go func() {
		h.HandleClientMessage(t.Context(), c2, []byte(`{"action":"subscribe","symbols":["AAPL.US"],"channels":["quote"]}`))
		close(resubDone)
	}()

	select {
	case <-unsubStarted:
	case <-time.After(time.Second):
		t.Fatal("unsubscribe did not start")
	}
	select {
	case <-resubDone:
		t.Fatal("resubscribe completed before zero-grace unsubscribe finished")
	case <-time.After(25 * time.Millisecond):
	}
	if ops := up.recordedOps(); len(ops) != 2 || ops[1] != "unsub:AAPL.US:quote" {
		t.Fatalf("ops before unsubRelease = %v", ops)
	}

	close(unsubRelease)
	select {
	case <-resubDone:
	case <-time.After(time.Second):
		t.Fatal("resubscribe did not complete")
	}
	wantOps := []string{"sub:AAPL.US:quote", "unsub:AAPL.US:quote", "sub:AAPL.US:quote"}
	if ops := up.recordedOps(); !slices.Equal(ops, wantOps) {
		t.Fatalf("ops = %v, want %v", ops, wantOps)
	}
}

func TestCanceledQueuedWireOperationDoesNotRollback(t *testing.T) {
	up := &orderingTestUpstream{}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{
		RatePerSec:    1000,
		Burst:         50,
		MaxConcurrent: 1,
		MaxQueueSize:  20,
	})
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
	defer h.Close()

	slotStarted := make(chan struct{})
	slotRelease := make(chan struct{})
	slotDone := make(chan struct{})
	go func() {
		_, _ = limiter.Do(t.Context(), PriorityHigh, "hold-slot", func(context.Context) (any, error) {
			close(slotStarted)
			<-slotRelease
			return nil, nil
		})
		close(slotDone)
	}()
	<-slotStarted
	defer func() {
		select {
		case <-slotRelease:
		default:
			close(slotRelease)
		}
	}()

	c1 := h.RegisterClient(newFakeSocket())
	ctx1, cancel1 := context.WithCancel(t.Context())
	subDone := make(chan struct{})
	go func() {
		h.HandleClientMessage(ctx1, c1, []byte(`{"action":"subscribe","symbols":["AAPL.US"],"channels":["quote"]}`))
		close(subDone)
	}()
	for limiter.Stats().QueuedHigh < 1 {
		time.Sleep(time.Millisecond)
	}
	cancel1()

	select {
	case <-subDone:
	case <-time.After(time.Second):
		t.Fatal("queued quote subscribe did not exit on cancel")
	}

	ctx2, cancel2 := context.WithCancel(t.Context())
	candleDone := make(chan struct{})
	go func() {
		h.HandleClientMessage(ctx2, c1, []byte(`{"action":"subscribe_candlesticks","symbol":"NVDA.US","period":"1m","session":"all"}`))
		close(candleDone)
	}()
	for limiter.Stats().QueuedHigh < 1 {
		time.Sleep(time.Millisecond)
	}
	cancel2()

	select {
	case <-candleDone:
	case <-time.After(time.Second):
		t.Fatal("queued candle subscribe did not exit on cancel")
	}

	close(slotRelease)
	<-slotDone

	if ops := up.recordedOps(); len(ops) != 0 {
		t.Fatalf("expected zero wire calls for never-started queued ops, got %v", ops)
	}
	stats := h.Stats()
	if stats.MarketSubscriptions != 0 || stats.CandlestickSubscriptions != 0 {
		t.Fatalf("unexpected active subscriptions: %+v", stats)
	}
}

func TestSameClientCandlestickSessionUpgradeUpdatesEntry(t *testing.T) {
	t.Run("success updates entry session without double counting", func(t *testing.T) {
		up := &orderingTestUpstream{}
		limiter := newTestLimiter()
		defer limiter.Close()
		h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
		defer h.Close()

		c1 := h.RegisterClient(newFakeSocket())
		h.HandleClientMessage(t.Context(), c1, []byte(`{"action":"subscribe_candlesticks","symbol":"AAPL.US","period":"1m","session":"intraday"}`))

		h.mu.Lock()
		entry := h.candleSubs["AAPL.US:1m"]
		h.mu.Unlock()
		if entry == nil || entry.session != SessionIntraday || entry.refCount != 1 {
			t.Fatalf("initial entry = %+v", entry)
		}

		h.HandleClientMessage(t.Context(), c1, []byte(`{"action":"subscribe_candlesticks","symbol":"AAPL.US","period":"1m","session":"all"}`))

		h.mu.Lock()
		entry = h.candleSubs["AAPL.US:1m"]
		live := h.liveCandles["AAPL.US:1m"]
		h.mu.Unlock()
		if entry == nil || entry.session != SessionAll || entry.refCount != 1 {
			t.Fatalf("upgraded entry = %+v, want session=all refCount=1", entry)
		}
		if live == nil || live.session != SessionAll {
			t.Fatalf("liveCandles = %+v, want session=all", live)
		}
		if _, ok := h.GetLiveCandlesticks("AAPL.US", Period1m, 1, AdjustNone, SessionAll); !ok {
			t.Fatal("GetLiveCandlesticks failed for upgraded SessionAll")
		}
	})

	t.Run("failed upgrade restores regular session for same client", func(t *testing.T) {
		var calls atomic.Int32
		up := &orderingTestUpstream{
			onSubscribeCandle: func(context.Context, string, PeriodKey, SessionMode) ([]NormalizedCandlestick, error) {
				if calls.Add(1) == 2 {
					return nil, errors.New("upgrade rejected")
				}
				return nil, nil
			},
		}
		limiter := newTestLimiter()
		defer limiter.Close()
		h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter, UnsubGrace: 0})
		defer h.Close()

		c1 := h.RegisterClient(newFakeSocket())
		h.HandleClientMessage(t.Context(), c1, []byte(`{"action":"subscribe_candlesticks","symbol":"AAPL.US","period":"1m","session":"intraday"}`))
		h.HandleClientMessage(t.Context(), c1, []byte(`{"action":"subscribe_candlesticks","symbol":"AAPL.US","period":"1m","session":"all"}`))

		h.mu.Lock()
		entry := h.candleSubs["AAPL.US:1m"]
		h.mu.Unlock()
		if entry == nil || entry.session != SessionIntraday || entry.refCount != 1 {
			t.Fatalf("rolled back entry = %+v, want session=regular refCount=1", entry)
		}

		h.RemoveClient(c1)
		deadline := time.Now().Add(time.Second)
		for {
			up.mu.Lock()
			n := up.unsubCandleCalls
			up.mu.Unlock()
			if n == 1 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("unsubCandleCalls = %d, want 1", n)
			}
			time.Sleep(time.Millisecond)
		}
	})
}

func TestMultiChannelSubscribeCancellationRollback(t *testing.T) {
	t.Run("canceled while second channel queued rolls back only started first channel", func(t *testing.T) {
		limiter := NewPriorityRateLimiter(RateLimiterOptions{
			RatePerSec:    1000,
			Burst:         50,
			MaxConcurrent: 1,
			MaxQueueSize:  20,
		})
		defer limiter.Close()

		blockerStarted := make(chan struct{})
		blockerRelease := make(chan struct{})
		blockerQueued := make(chan struct{})
		up := &orderingTestUpstream{
			onSubscribe: func(_ context.Context, _ []string, channels []SubscribeChannel) error {
				if channels[0] == ChannelQuote {
					go func() {
						_, _ = limiter.Do(t.Context(), PriorityHigh, "hold-slot", func(context.Context) (any, error) {
							close(blockerStarted)
							<-blockerRelease
							return nil, nil
						})
					}()
					for limiter.Stats().QueuedHigh == 0 {
						time.Sleep(time.Millisecond)
					}
					close(blockerQueued)
				}
				return nil
			},
		}
		h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
		defer h.Close()

		c1 := h.RegisterClient(newFakeSocket())
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			h.HandleClientMessage(ctx, c1, []byte(`{"action":"subscribe","symbols":["AAPL.US"],"channels":["quote","depth"]}`))
			close(done)
		}()

		<-blockerQueued
		<-blockerStarted
		for limiter.Stats().QueuedHigh == 0 {
			time.Sleep(time.Millisecond)
		}
		cancel()
		close(blockerRelease)

		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("multi-channel subscribe did not exit on cancel")
		}

		wantOps := []string{"sub:AAPL.US:quote", "unsub:AAPL.US:quote"}
		if ops := up.recordedOps(); !slices.Equal(ops, wantOps) {
			t.Fatalf("ops = %v, want %v", ops, wantOps)
		}
		if h.Stats().MarketSubscriptions != 0 {
			t.Fatalf("MarketSubscriptions = %d, want 0", h.Stats().MarketSubscriptions)
		}
	})

	t.Run("canceled while second channel started rolls back both in reverse order", func(t *testing.T) {
		depthStarted := make(chan struct{})
		depthRelease := make(chan struct{})
		up := &orderingTestUpstream{
			onSubscribe: func(_ context.Context, _ []string, channels []SubscribeChannel) error {
				if channels[0] == ChannelDepth {
					close(depthStarted)
					<-depthRelease
				}
				return nil
			},
		}
		limiter := newTestLimiter()
		defer limiter.Close()
		h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
		defer h.Close()

		c1 := h.RegisterClient(newFakeSocket())
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			h.HandleClientMessage(ctx, c1, []byte(`{"action":"subscribe","symbols":["AAPL.US"],"channels":["quote","depth"]}`))
			close(done)
		}()

		<-depthStarted
		cancel()
		close(depthRelease)

		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("multi-channel subscribe did not finish rollback")
		}

		wantOps := []string{"sub:AAPL.US:quote", "sub:AAPL.US:depth", "unsub:AAPL.US:depth", "unsub:AAPL.US:quote"}
		if ops := up.recordedOps(); !slices.Equal(ops, wantOps) {
			t.Fatalf("ops = %v, want %v", ops, wantOps)
		}
		if h.Stats().MarketSubscriptions != 0 {
			t.Fatalf("MarketSubscriptions = %d, want 0", h.Stats().MarketSubscriptions)
		}
	})
}

func TestMultiChannelFailureRescuesGracePeriodEntry(t *testing.T) {
	up := &orderingTestUpstream{
		onSubscribe: func(_ context.Context, _ []string, channels []SubscribeChannel) error {
			if channels[0] == ChannelDepth {
				return errors.New("depth failed")
			}
			return nil
		},
	}
	limiter := newTestLimiter()
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter, UnsubGrace: 30 * time.Millisecond})
	defer h.Close()

	c1 := h.RegisterClient(newFakeSocket())
	h.HandleClientMessage(t.Context(), c1, []byte(`{"action":"subscribe","symbols":["AAPL.US"],"channels":["quote"]}`))
	h.HandleClientMessage(t.Context(), c1, []byte(`{"action":"unsubscribe","symbols":["AAPL.US"],"channels":["quote"]}`))

	c2 := h.RegisterClient(newFakeSocket())
	h.HandleClientMessage(t.Context(), c2, []byte(`{"action":"subscribe","symbols":["AAPL.US"],"channels":["quote","depth"]}`))

	deadline := time.Now().Add(time.Second)
	for {
		if h.Stats().MarketSubscriptions == 0 && slices.Contains(up.recordedOps(), "unsub:AAPL.US:quote") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("rescued grace-period quote leaked: stats=%+v ops=%v", h.Stats(), up.recordedOps())
		}
		time.Sleep(time.Millisecond)
	}
}
