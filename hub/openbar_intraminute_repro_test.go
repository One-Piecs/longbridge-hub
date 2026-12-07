package hub

import (
	"testing"
	"time"
)

func TestOpenbarIntraminuteAfterSameSecond(t *testing.T) {
	s := newCandleSeriesState("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	ts := time.Date(2026, 12, 7, 10, 0, 0, 0, tzNewYork).Unix()
	for _, tr := range []NormalizedTrade{{Time: ts, Price: 100, Volume: 10, TradeSession: TradeSessionIntraday}, {Time: ts, Price: 101, Volume: 11, TradeSession: TradeSessionIntraday}} {
		s.applyTrade(nil, "realtime", tr)
	}
	if !s.bars[0].Ambiguous {
		t.Fatal("same-second ambiguity lost")
	}
	before := s.bars[0].Volume
	events := s.applyTrade(nil, "realtime", NormalizedTrade{Time: ts + 1, Price: 102, Volume: 12, TradeSession: TradeSessionIntraday})
	if len(events) != 1 || events[0].Candlestick.Close != 102 || events[0].IsConfirmed || !events[0].Candlestick.Ambiguous {
		t.Fatalf("later price not provisional: %+v", events)
	}
	// The row stays flagged ambiguous, but the trades after the tie are real and belong
	// to this minute: freezing the volume made a live chart under-report the bar. Replays
	// are still rejected by trade fingerprint, so accumulation cannot double count one
	// packet twice.
	if s.bars[0].Volume != before+12 {
		t.Fatalf("volume = %d, want %d: later trades in the minute must be counted", s.bars[0].Volume, before+12)
	}
	next := s.applyTrade(nil, "realtime", NormalizedTrade{Time: ts + 60, Price: 103, Volume: 10, TradeSession: TradeSessionIntraday})
	for _, event := range next {
		if event.IsConfirmed && event.Candlestick.Time == ts {
			t.Fatal("ambiguous bar was confirmed")
		}
	}
}

func TestOpenbarIntraminuteAfterSeedOverlap(t *testing.T) {
	ts := time.Date(2026, 12, 7, 10, 0, 0, 0, tzNewYork).Unix()
	s := newCandleSeriesState("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", []NormalizedCandlestick{{Time: ts, Session: TradeSessionIntraday, Open: 100, High: 100, Low: 100, Close: 100, Volume: 10}})
	s.applyTrade(nil, "realtime", NormalizedTrade{Time: ts + 1, Price: 101, Volume: 10, TradeSession: TradeSessionIntraday})
	ev := s.applyTrade(nil, "realtime", NormalizedTrade{Time: ts + 2, Price: 102, Volume: 10, TradeSession: TradeSessionIntraday})
	if len(ev) != 1 || ev[0].Candlestick.Close != 102 || !ev[0].Candlestick.Ambiguous || ev[0].IsConfirmed {
		t.Fatalf("seeded current bar stopped: %+v", ev)
	}
}

func TestOpenbarPriceAfterAmbiguousVolumeOnly(t *testing.T) {
	ts := time.Date(2026, 12, 7, 10, 0, 0, 0, tzNewYork).Unix()
	s := newCandleSeriesState("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	odd := NormalizedTrade{Time: ts, Price: 100, Volume: 10, TradeType: "I", TradeSession: TradeSessionIntraday}
	s.applyTrade(nil, "realtime", odd)
	s.applyTrade(nil, "realtime", odd)
	ev := s.applyTrade(nil, "realtime", NormalizedTrade{Time: ts + 1, Price: 102, Volume: 1, TradeSession: TradeSessionIntraday})
	if len(ev) != 1 || ev[0].Candlestick.Open != 102 || ev[0].Candlestick.Low != 102 {
		t.Fatalf("first price missing after ambiguous volume-only trades: %+v", ev)
	}
}
