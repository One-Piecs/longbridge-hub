package hub

import (
	"testing"
	"time"
)

func TestCandleSeriesKeepsCrossSessionOrderAndTailIndexes(t *testing.T) {
	base := time.Date(2026, 11, 25, 9, 30, 0, 0, tzNewYork).Unix()
	st := newCandleSeriesState("SOXL.US", MarketUS, Period1m, SessionAll, "USMain", nil)
	for _, row := range []struct {
		at      int64
		session TradeSessionName
	}{
		{base, TradeSessionPre},
		{base + 120, TradeSessionIntraday},
		{base + 180, TradeSessionPre},
	} {
		st.appendNewBar("realtime", row.session, NormalizedCandlestick{Time: row.at, Session: row.session, Close: 1}, true, nil)
	}
	for i, want := range []int64{base, base + 120, base + 180} {
		if st.bars[i].Time != want {
			t.Fatalf("bar %d time = %d, want %d; bars=%+v", i, st.bars[i].Time, want, st.bars)
		}
	}
	for session, tail := range st.tails {
		if st.bars[tail.index].Session != session || st.bars[tail.index].Time != tail.candle.Time {
			t.Fatalf("invalid %s tail index: %+v, bars=%+v", session, tail, st.bars)
		}
	}
}

func TestCandleSeriesSameTimestampDifferentSessionsRemainDistinct(t *testing.T) {
	st := newCandleSeriesState("SOXL.US", MarketUS, Period1m, SessionAll, "USMain", nil)
	for _, session := range []TradeSessionName{TradeSessionPre, TradeSessionIntraday} {
		st.appendNewBar("realtime", session, NormalizedCandlestick{Time: 100, Session: session, Close: 1}, true, nil)
	}
	if len(st.bars) != 2 {
		t.Fatalf("same timestamp across sessions collapsed: %+v", st.bars)
	}
	for session, tail := range st.tails {
		if st.bars[tail.index].Session != session {
			t.Fatalf("invalid %s tail index: %+v", session, tail)
		}
	}
}

func TestLiveCandleRingOrdersAndSeparatesSessions(t *testing.T) {
	rows := sortAndTrimCandles([]NormalizedCandlestick{
		{Time: 200, Session: TradeSessionPre, Close: 2},
		{Time: 100, Session: TradeSessionIntraday, Close: 1},
	})
	rows, _ = mergeCandleSeries(rows, NormalizedCandlestick{Time: 200, Session: TradeSessionIntraday, Close: 3})
	rows, _ = mergeCandleSeries(rows, NormalizedCandlestick{Time: 150, Session: TradeSessionPre, Close: 4})
	if len(rows) != 4 {
		t.Fatalf("expected four distinct rows, got %+v", rows)
	}
	for i := 1; i < len(rows); i++ {
		if compareCandleIdentity(rows[i-1], rows[i]) >= 0 {
			t.Fatalf("unordered rows: %+v", rows)
		}
	}
}

func TestCandleSeriesTrimMaintainsTailIndexes(t *testing.T) {
	st := newCandleSeriesState("SOXL.US", MarketUS, Period1m, SessionAll, "USMain", nil)
	for i := range maxCandlestickAggBars*2 + 2 {
		session := TradeSessionIntraday
		if i%2 == 0 {
			session = TradeSessionPre
		}
		st.appendNewBar("realtime", session, NormalizedCandlestick{Time: int64(i), Session: session, Close: 1}, true, nil)
	}
	if len(st.bars) > maxCandlestickAggBars*2 {
		t.Fatalf("ring not bounded: %d", len(st.bars))
	}
	for session, tail := range st.tails {
		if tail.index < 0 || tail.index >= len(st.bars) || st.bars[tail.index].Session != session || st.bars[tail.index].Time != tail.candle.Time {
			t.Fatalf("invalid %s tail after trim: %+v", session, tail)
		}
	}
}
