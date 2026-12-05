package hub

import (
	"testing"
	"time"

	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
)

func TestVolumeOnlyWaitsForPriceAndDoesNotConfirm(t *testing.T) {
	start := time.Date(2026, 11, 25, 9, 30, 0, 0, tzNewYork)
	st := newCandleSeriesState("SOXL.US", MarketUS, Period1m, SessionAll, "USMain", nil)
	if got := st.mergeTick(nil, "realtime", TradeSessionIntraday, start.Unix(), 0, 7, 0, updateVolume); len(got) != 0 {
		t.Fatalf("published volume-only row: %+v", got)
	}
	got := st.mergeTick(nil, "realtime", TradeSessionIntraday, start.Add(10*time.Second).Unix(), 101, 2, 202, updateAll)
	if len(got) != 1 || got[0].IsConfirmed || got[0].Candlestick.Open != 101 || got[0].Candlestick.Close != 101 || got[0].Candlestick.Volume != 9 {
		t.Fatalf("price event did not preserve earlier volume: %+v", got)
	}
	st.mergeTick(nil, "realtime", TradeSessionIntraday, start.Add(time.Minute).Unix(), 0, 3, 0, updateVolume)
	got = st.mergeTick(nil, "realtime", TradeSessionIntraday, start.Add(2*time.Minute).Unix(), 102, 1, 102, updateAll)
	for _, ev := range got {
		if ev.IsConfirmed && ev.Candlestick.Time == start.Add(time.Minute).Unix() {
			t.Fatalf("confirmed a bar without a price: %+v", ev)
		}
	}
}

func TestUnknownTradeSessionIsNotPublishedAsIntraday(t *testing.T) {
	if got := mapProtoTradeSession(quotev1.TradeSession(999)); got != TradeSessionUnknown {
		t.Fatalf("unknown session mapped to %q", got)
	}
	if candleSessionMatches(SessionAll, TradeSessionUnknown) || candleSessionMatches(SessionIntraday, TradeSessionUnknown) {
		t.Fatal("unknown session passed client filter")
	}
}

func TestTradePriceUsesEventTimeWithinBar(t *testing.T) {
	start := time.Date(2026, 11, 25, 9, 30, 0, 0, tzNewYork)
	st := newCandleSeriesState("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	st.mergeTick(nil, "realtime", TradeSessionIntraday, start.Add(50*time.Second).Unix(), 101, 1, 101, updateAll)
	st.mergeTick(nil, "realtime", TradeSessionIntraday, start.Add(10*time.Second).Unix(), 100, 1, 100, updateAll)
	bar := st.bars[0]
	if bar.Open != 100 || bar.Close != 101 || bar.High != 101 || bar.Low != 100 || bar.Volume != 2 {
		t.Fatalf("unexpected event-time OHLCV: %+v", bar)
	}
	st.mergeTick(nil, "realtime", TradeSessionIntraday, start.Add(50*time.Second).Unix(), 102, 1, 102, updateAll)
	if !st.bars[0].Ambiguous {
		t.Fatal("same-second conflicting price ordering was not marked ambiguous")
	}
}
