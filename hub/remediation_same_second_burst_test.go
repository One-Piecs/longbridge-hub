package hub

import (
	"testing"
	"time"
)

// A same-second burst must keep the bar live: the ordering within that second is
// unknown (so the row stays ambiguous), but every trade still belongs to the bar and
// its volume must be counted. Freezing on the first tie made K-lines look like they
// only advanced once per minute while quotes kept moving.
func TestSameSecondTradeBurstKeepsBarLive(t *testing.T) {
	st := newCandleSeriesState("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	at := time.Date(2026, 12, 7, 10, 0, 0, 0, tzNewYork).Unix()

	for i, price := range []float64{100, 101, 102} {
		events := st.applyTrade(nil, "realtime", NormalizedTrade{
			Time: at, Price: price, Volume: 1, TradeSession: TradeSessionIntraday,
		})
		if len(events) != 1 {
			t.Fatalf("trade %d at the same second produced %d events, want 1 (bar froze)", i, len(events))
		}
	}
	bar := st.bars[0]
	if bar.Volume != 3 {
		t.Fatalf("volume = %d, want 3: same-second trades must still be counted", bar.Volume)
	}
	if bar.High != 102 || bar.Low != 100 {
		t.Fatalf("high/low = %v/%v, want 102/100", bar.High, bar.Low)
	}
	if !bar.Ambiguous {
		t.Fatal("bar lost its ambiguity flag: ordering inside one second is still unknown")
	}

	// A later second is orderable again: it takes over Close and keeps accumulating.
	events := st.applyTrade(nil, "realtime", NormalizedTrade{
		Time: at + 5, Price: 99, Volume: 2, TradeSession: TradeSessionIntraday,
	})
	if len(events) != 1 {
		t.Fatalf("later-second trade produced %d events, want 1", len(events))
	}
	bar = st.bars[0]
	if bar.Close != 99 || bar.Volume != 5 || bar.Low != 99 {
		t.Fatalf("bar = close %v volume %d low %v, want 99/5/99", bar.Close, bar.Volume, bar.Low)
	}
	if !bar.Ambiguous {
		t.Fatal("ambiguity from the earlier second was dropped")
	}
}

// The reported symptom was a K-line that looked like it updated once per minute while
// quotes kept moving. Every trade must reach the subscriber, even when several land in
// the same second.
func TestSameSecondBurstPublishesEveryTradeToSubscribers(t *testing.T) {
	up := &stubSubUpstream{}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
	defer h.Close()
	sock := newFakeSocket()
	h.HandleClientMessage(t.Context(), h.RegisterClient(sock), []byte(`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"all"}`))

	at := time.Now().Unix()
	for _, price := range []float64{100, 101, 102} {
		up.getListeners().OnCandlestick(NormalizedPushCandlestick{Symbol: "SOXL.US", Period: Period1m, Candlestick: NormalizedCandlestick{
			Time: at, Timestamp: unixToISOUTC(at), Session: TradeSessionIntraday, Close: price, Volume: 1,
		}})
	}

	sock.mu.Lock()
	defer sock.mu.Unlock()
	bars := 0
	for _, msg := range sock.sent {
		if msg["type"] == "candlestick" {
			bars++
		}
	}
	if bars < 3 {
		t.Fatalf("subscriber received %d candlestick frames for 3 trades in one second, want 3", bars)
	}
}
