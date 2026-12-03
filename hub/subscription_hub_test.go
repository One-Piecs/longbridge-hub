package hub

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"
)

type fakeSocket struct {
	mu     sync.Mutex
	open   bool
	closed bool
	sent   []map[string]any
}

func newFakeSocket() *fakeSocket {
	return &fakeSocket{open: true}
}

func (f *fakeSocket) IsOpen() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.open
}

func (f *fakeSocket) BufferedAmount() int {
	return 0
}

func (f *fakeSocket) Send(data []byte) error {
	var msg map[string]any
	if err := json.Unmarshal(data, &msg); err != nil {
		return err
	}
	f.mu.Lock()
	f.sent = append(f.sent, msg)
	f.mu.Unlock()
	return nil
}

func (f *fakeSocket) Close(int, string) error {
	f.mu.Lock()
	f.open = false
	f.closed = true
	f.mu.Unlock()
	return nil
}

type stubSubUpstream struct {
	mu                  sync.Mutex
	listeners           UpstreamListeners
	subscribeCalls      int
	subscribedSymbols   [][]string
	unsubscribeCalls    int
	subCandleCalls      int
	unsubCandleCalls    int
	shouldFailSubscribe bool
}

func (s *stubSubUpstream) SetListeners(l UpstreamListeners) {
	s.mu.Lock()
	s.listeners = l
	s.mu.Unlock()
}

func (s *stubSubUpstream) getListeners() UpstreamListeners {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.listeners
}

func (s *stubSubUpstream) Meta(context.Context) (UpstreamMeta, error) {
	return UpstreamMeta{Ready: true, Status: "connected", AuthMode: "oauth", Packages: make([]UpstreamPackageInfo, 0)}, nil
}

func (s *stubSubUpstream) Quote(_ context.Context, symbols []string) ([]NormalizedQuote, error) {
	out := make([]NormalizedQuote, 0, len(symbols))
	for _, sym := range symbols {
		out = append(out, NormalizedQuote{
			Symbol:      sym,
			Market:      MustDetectMarket(sym),
			LastDone:    new(100.0),
			PrevClose:   new(99.0),
			Open:        new(99.5),
			High:        new(101.0),
			Low:         new(98.5),
			Timestamp:   "2026-11-25T14:30:00.000Z",
			Time:        1795617000,
			Volume:      1000,
			Turnover:    new(100000.0),
			TradeStatus: "Normal",
		})
	}
	return out, nil
}

func (s *stubSubUpstream) StaticInfo(context.Context, []string) ([]NormalizedStaticInfo, error) {
	return make([]NormalizedStaticInfo, 0), nil
}
func (s *stubSubUpstream) Candlesticks(context.Context, string, PeriodKey, int, AdjustMode, SessionMode) ([]NormalizedCandlestick, error) {
	return make([]NormalizedCandlestick, 0), nil
}
func (s *stubSubUpstream) HistoryCandlesticksByDate(context.Context, string, PeriodKey, AdjustMode, string, string, SessionMode) ([]NormalizedCandlestick, error) {
	return make([]NormalizedCandlestick, 0), nil
}
func (s *stubSubUpstream) HistoryCandlesticksByOffset(context.Context, string, PeriodKey, AdjustMode, bool, string, int, SessionMode) ([]NormalizedCandlestick, error) {
	return make([]NormalizedCandlestick, 0), nil
}
func (s *stubSubUpstream) Depth(_ context.Context, sym string) (NormalizedDepth, error) {
	return NormalizedDepth{Symbol: sym, Market: MarketUS, Asks: make([]NormalizedDepthLevel, 0), Bids: make([]NormalizedDepthLevel, 0), Timestamp: "2026-11-25T14:30:00.000Z"}, nil
}
func (s *stubSubUpstream) Trades(context.Context, string, int) ([]NormalizedTrade, error) {
	return make([]NormalizedTrade, 0), nil
}
func (s *stubSubUpstream) Intraday(context.Context, string, SessionMode) ([]NormalizedIntradayLine, error) {
	return make([]NormalizedIntradayLine, 0), nil
}
func (s *stubSubUpstream) CalcIndexes(context.Context, []string, []CalcIndexKey) ([]NormalizedCalcIndex, error) {
	return make([]NormalizedCalcIndex, 0), nil
}
func (s *stubSubUpstream) TradingSession(context.Context) ([]NormalizedTradingSession, error) {
	return make([]NormalizedTradingSession, 0), nil
}
func (s *stubSubUpstream) TradingDays(_ context.Context, m MarketCode, _, _ string) (NormalizedTradingDays, error) {
	return NormalizedTradingDays{Market: m, TradingDays: make([]string, 0), HalfTradingDays: make([]string, 0)}, nil
}

func (s *stubSubUpstream) Subscribe(_ context.Context, symbols []string, _ []SubscribeChannel) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.shouldFailSubscribe {
		return NewHubError(503, "AUTH_REQUIRED", "not logged in")
	}
	s.subscribeCalls++
	s.subscribedSymbols = append(s.subscribedSymbols, append([]string(nil), symbols...))
	return nil
}

func (s *stubSubUpstream) Unsubscribe(context.Context, []string, []SubscribeChannel) error {
	s.mu.Lock()
	s.unsubscribeCalls++
	s.mu.Unlock()
	return nil
}

func (s *stubSubUpstream) SubscribeCandlesticks(context.Context, string, PeriodKey, SessionMode) ([]NormalizedCandlestick, error) {
	s.mu.Lock()
	s.subCandleCalls++
	s.mu.Unlock()
	return []NormalizedCandlestick{{
		Time:      1795617000,
		Timestamp: "2026-11-25T14:30:00.000Z",
		Open:      100,
		High:      101,
		Low:       99,
		Close:     100.5,
		Volume:    500,
		Turnover:  new(50000.0),
		Session:   TradeSessionIntraday,
	}}, nil
}

func (s *stubSubUpstream) UnsubscribeCandlesticks(context.Context, string, PeriodKey) error {
	s.mu.Lock()
	s.unsubCandleCalls++
	s.mu.Unlock()
	return nil
}

func (s *stubSubUpstream) Close() error { return nil }

func TestSubscriptionHubRefcountsGraceAndOvernightMerge(t *testing.T) {
	up := &stubSubUpstream{}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 50, Burst: 10, MaxConcurrent: 4, MaxQueueSize: 50})
	defer limiter.Close()
	hub := NewSubscriptionHub(SubscriptionHubOptions{
		Upstream:         up,
		Limiter:          limiter,
		MaxSubscriptions: 5,
		UnsubGrace:       40 * time.Millisecond,
	})
	defer hub.Close()

	c1 := newFakeSocket()
	c2 := newFakeSocket()
	s1 := hub.RegisterClient(c1)
	s2 := hub.RegisterClient(c2)

	hub.HandleClientMessage(t.Context(), s1, []byte(`{"action":"subscribe","symbols":["AAPL.US","00700.HK"]}`))
	hub.HandleClientMessage(t.Context(), s2, []byte(`{"action":"subscribe","symbols":["AAPL.US"]}`))

	up.mu.Lock()
	if up.subscribeCalls != 1 || len(up.subscribedSymbols[0]) != 2 || up.subscribedSymbols[0][1] != "700.HK" {
		t.Fatalf("unexpected subscribeCalls=%d symbols=%v", up.subscribeCalls, up.subscribedSymbols)
	}
	up.mu.Unlock()

	up.getListeners().OnQuote(NormalizedPushQuote{
		Symbol:          "AAPL.US",
		Market:          MarketUS,
		LastDone:        new(102.5),
		Open:            new(100.0),
		High:            new(103.0),
		Low:             new(99.0),
		Timestamp:       "2026-11-25T05:00:00.000Z",
		Time:            1795582800,
		Volume:          1200,
		Turnover:        new(123000.0),
		TradeStatus:     "Normal",
		TradeSession:    TradeSessionOvernight,
		CurrentVolume:   200,
		CurrentTurnover: new(20500.0),
	})

	live, ok := hub.GetLiveQuote("AAPL.US")
	if !ok || live.OvernightQuote == nil || live.OvernightQuote.LastDone == nil || *live.OvernightQuote.LastDone != 102.5 {
		t.Fatalf("expected OvernightQuote.LastDone=102.5, got %+v", live.OvernightQuote)
	}
	if live.OvernightQuote.Volume != 200 {
		t.Fatalf("expected OvernightQuote.Volume=200, got %d", live.OvernightQuote.Volume)
	}
	if live.LastDone == nil || *live.LastDone != 100.0 {
		t.Fatalf("expected Intraday LastDone=100 preserved, got %v", live.LastDone)
	}

	// Remove client 2: AAPL.US refCount drops to 1 -> must NOT unsubscribe.
	hub.RemoveClient(s2)
	time.Sleep(60 * time.Millisecond)
	up.mu.Lock()
	if up.unsubscribeCalls != 0 {
		t.Fatalf("expected 0 unsubscribes while s1 active, got %d", up.unsubscribeCalls)
	}
	up.mu.Unlock()

	// Remove client 1: grace expires -> upstream unsubscribes both symbols.
	hub.RemoveClient(s1)
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		up.mu.Lock()
		n := up.unsubscribeCalls
		up.mu.Unlock()
		if n == 2 {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("expected 2 unsubscribe calls after grace period")
}

func TestSubscriptionHubCandlestickRingOutOfOrderAndRollback(t *testing.T) {
	up := &stubSubUpstream{}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 50, Burst: 10, MaxConcurrent: 4, MaxQueueSize: 50})
	defer limiter.Close()
	hub := NewSubscriptionHub(SubscriptionHubOptions{
		Upstream:         up,
		Limiter:          limiter,
		MaxSubscriptions: 5,
		UnsubGrace:       0,
	})
	defer hub.Close()

	c1 := newFakeSocket()
	s1 := hub.RegisterClient(c1)

	hub.HandleClientMessage(t.Context(), s1, []byte(`{"action":"subscribe_candlesticks","symbol":"NVDA.US","period":"1m","session":"all"}`))

	up.getListeners().OnCandlestick(NormalizedPushCandlestick{
		Symbol:      "NVDA.US",
		Market:      MarketUS,
		Period:      Period1m,
		IsConfirmed: false,
		Candlestick: NormalizedCandlestick{
			Time:      1795617060,
			Timestamp: "2026-11-25T14:31:00.000Z",
			Open:      100.5,
			High:      101.2,
			Low:       100.4,
			Close:     101.1,
			Volume:    120,
			Turnover:  new(12100.0),
			Session:   TradeSessionIntraday,
		},
	})

	// Out-of-order confirmed close for previous bar.
	up.getListeners().OnCandlestick(NormalizedPushCandlestick{
		Symbol:      "NVDA.US",
		Market:      MarketUS,
		Period:      Period1m,
		IsConfirmed: true,
		Candlestick: NormalizedCandlestick{
			Time:      1795617000,
			Timestamp: "2026-11-25T14:30:00.000Z",
			Open:      100,
			High:      101,
			Low:       99,
			Close:     100.8,
			Volume:    550,
			Turnover:  new(55000.0),
			Session:   TradeSessionIntraday,
		},
	})

	bars, ok := hub.GetLiveCandlesticks("NVDA.US", Period1m, 2, AdjustNone, SessionAll)
	if !ok || len(bars) != 2 {
		t.Fatalf("expected 2 live bars, got ok=%v len=%d", ok, len(bars))
	}
	if bars[0].Close != 100.8 || bars[0].Volume != 550 || bars[1].Time != 1795617060 {
		t.Fatalf("unexpected ring bars: %+v", bars)
	}

	// Verify rollback on subscribe failure.
	up.mu.Lock()
	up.shouldFailSubscribe = true
	up.mu.Unlock()
	hub.HandleClientMessage(t.Context(), s1, []byte(`{"action":"subscribe","symbols":["TSLA.US"]}`))
	if hub.Stats().MarketSubscriptions != 0 {
		t.Fatalf("expected MarketSubscriptions=0 after rollback, got %d", hub.Stats().MarketSubscriptions)
	}
}
