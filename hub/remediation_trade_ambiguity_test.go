package hub

import (
	"testing"
	"time"
)

func TestIndistinguishableTradesRaiseAmbiguityWithoutClaimingDeduplication(t *testing.T) {
	st := newCandleSeriesState("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	when := time.Date(2026, 11, 25, 9, 30, 0, 0, tzNewYork).Unix()
	trade := NormalizedTrade{Time: when, Price: 100, Volume: 10, TradeSession: TradeSessionIntraday}
	if events := st.applyTrade(nil, "realtime", trade); len(events) != 1 || events[0].Candlestick.Ambiguous {
		t.Fatalf("first trade was not accepted: %+v", events)
	}
	events := st.applyTrade(nil, "realtime", trade)
	if len(events) != 1 || !events[0].Candlestick.Ambiguous || st.bars[0].Volume != 10 {
		t.Fatalf("indistinguishable trade did not stop uncertain aggregation: events=%+v bars=%+v", events, st.bars)
	}
	next := trade
	next.Time += 60
	events = st.applyTrade(nil, "realtime", next)
	for _, event := range events {
		if event.IsConfirmed && event.Candlestick.Time == when {
			t.Fatal("ambiguous bar was confirmed")
		}
	}
}

func TestAmbiguousCandleInvalidatesCacheAndNotifiesSubscriber(t *testing.T) {
	up := &stubSubUpstream{}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
	defer h.Close()
	socket := newFakeSocket()
	h.HandleClientMessage(t.Context(), h.RegisterClient(socket), []byte(`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"intraday"}`))
	// An invalidation event carries the gap it cannot verify.
	up.getListeners().OnCandlestick(NormalizedPushCandlestick{
		Symbol: "SOXL.US", Period: Period1m,
		Candlestick: NormalizedCandlestick{Time: 1795617000, Session: TradeSessionIntraday, Ambiguous: true, Volume: 1000},
		Gap:         &CandleGap{From: 1795616940, To: 1795617000, Reason: "overflow"},
	})
	if _, ok := h.GetLiveCandlesticks("SOXL.US", Period1m, 1, AdjustNone, SessionIntraday); ok {
		t.Fatal("ambiguous candle remained in live cache")
	}
	socket.mu.Lock()
	defer socket.mu.Unlock()
	notified := false
	for _, msg := range socket.sent {
		if msg["type"] == "error" && msg["code"] == "CANDLE_AMBIGUOUS" {
			notified = true
		}
		if msg["type"] == "candlestick" {
			t.Fatalf("ambiguous candle was published: %+v", msg)
		}
	}
	if !notified {
		t.Fatal("subscriber was not notified of ambiguity")
	}
}

func TestSeedOverlapAndLateTradeRequireReconciliation(t *testing.T) {
	when := time.Date(2026, 11, 25, 9, 30, 0, 0, tzNewYork).Unix()
	t.Run("seed overlap in confirmed mode", func(t *testing.T) {
		st := newCandleSeriesState("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", []NormalizedCandlestick{{Time: when, Session: TradeSessionIntraday, Open: 100, High: 100, Low: 100, Close: 100, Volume: 10}})
		events := st.applyTrade(nil, "confirmed", NormalizedTrade{Time: when + 10, Price: 100, Volume: 5, TradeSession: TradeSessionIntraday})
		if len(events) != 1 || !events[0].Candlestick.Ambiguous || st.bars[0].Volume != 10 {
			t.Fatalf("seed overlap was not isolated: events=%+v bars=%+v", events, st.bars)
		}
	})
	t.Run("older bar", func(t *testing.T) {
		st := newCandleSeriesState("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
		trade := NormalizedTrade{Time: when, Price: 100, Volume: 1, TradeSession: TradeSessionIntraday}
		st.applyTrade(nil, "realtime", trade)
		trade.Time += 60
		st.applyTrade(nil, "realtime", trade)
		trade.Time -= 60
		events := st.applyTrade(nil, "realtime", trade)
		if len(events) != 1 || !events[0].Candlestick.Ambiguous {
			t.Fatalf("late trade was silently discarded: %+v", events)
		}
	})
}

func TestTradeFingerprintCapacityFailsClosed(t *testing.T) {
	st := newCandleSeriesState("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	when := time.Date(2026, 11, 25, 9, 30, 0, 0, tzNewYork).Unix()
	for i := range maxCandleTradeFingerprints {
		events := st.applyTrade(nil, "confirmed", NormalizedTrade{Time: when, Price: 100, Volume: int64(i + 1), TradeSession: TradeSessionIntraday})
		if len(events) != 0 {
			t.Fatalf("distinct trade %d was rejected: %+v", i, events)
		}
	}
	events := st.applyTrade(nil, "confirmed", NormalizedTrade{Time: when, Price: 100, Volume: maxCandleTradeFingerprints + 1, TradeSession: TradeSessionIntraday})
	if len(events) != 1 || !events[0].Candlestick.Ambiguous || len(st.tails[TradeSessionIntraday].trades) != maxCandleTradeFingerprints {
		t.Fatalf("fingerprint capacity did not fail closed: events=%+v", events)
	}
}

func TestTrimmedNewSessionTailDoesNotPanic(t *testing.T) {
	st := newCandleSeriesState("SOXL.US", MarketUS, Period1m, SessionAll, "USMain", nil)
	later := time.Date(2026, 11, 26, 10, 0, 0, 0, tzNewYork).Unix()
	st.bars = make([]NormalizedCandlestick, maxCandlestickAggBars*2)
	for i := range st.bars {
		st.bars[i] = NormalizedCandlestick{Time: later + int64(i*60), Session: TradeSessionIntraday, Close: 100}
	}
	last := len(st.bars) - 1
	st.tails[TradeSessionIntraday] = &candleTail{index: last, candle: st.bars[last], openUpdated: true}
	earlier := time.Date(2026, 11, 25, 5, 0, 0, 0, tzNewYork).Unix()
	st.applyTrade(nil, "realtime", NormalizedTrade{Time: earlier, Price: 100, Volume: 1, TradeSession: TradeSessionPre})
	if _, ok := st.tails[TradeSessionPre]; ok {
		t.Fatal("trimmed tail was retained")
	}
}

// Ambiguity without a gap is row-level (two prices inside one second cannot be
// ordered). It must be forwarded with its flag and must not dirty a healthy series:
// treating it as an invalidation broke overnight synthesis on normal activity.
func TestRowLevelAmbiguityDoesNotInvalidateSeries(t *testing.T) {
	up := &stubSubUpstream{}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
	defer h.Close()
	socket := newFakeSocket()
	h.HandleClientMessage(t.Context(), h.RegisterClient(socket), []byte(`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"intraday"}`))

	up.getListeners().OnCandlestick(NormalizedPushCandlestick{Symbol: "SOXL.US", Period: Period1m, Candlestick: NormalizedCandlestick{
		Time: 1795617060, Session: TradeSessionIntraday, Close: 45, Volume: 100, Ambiguous: true,
	}})

	socket.mu.Lock()
	defer socket.mu.Unlock()
	for _, msg := range socket.sent {
		if msg["type"] == "error" && msg["code"] == "CANDLE_AMBIGUOUS" {
			t.Fatalf("row-level ambiguity was escalated to a series invalidation: %+v", msg)
		}
	}
	published := false
	for _, msg := range socket.sent {
		if msg["type"] == "candlestick" {
			published = true
		}
	}
	if !published {
		t.Fatal("row-level ambiguous row was not forwarded")
	}
	if bars, ok := h.GetLiveCandlesticks("SOXL.US", Period1m, 1, AdjustNone, SessionIntraday); !ok || len(bars) != 1 {
		t.Fatalf("live cache was dropped for a row-level ambiguity: %+v ok=%v", bars, ok)
	}
}
