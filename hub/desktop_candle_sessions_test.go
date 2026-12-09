package hub

import (
	"testing"
	"time"
)

func TestDesktopCandleSessionBucketsAndClose(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	at := func(day, hour, minute int) time.Time { return time.Date(2026, 12, day, hour, minute, 0, 0, loc) }
	q := Query{Symbol: "AAPL.US", Period: "1h", Session: "all", Adjustment: "none", Count: 10}
	meta := DesktopCandleMetadata{Board: "USMain", From: "2026-12-08", To: "2026-12-10", TradeDays: []string{"2026-12-08", "2026-12-09", "2026-12-10"}, FetchedAt: at(9, 9, 0)}
	s, err := newDesktopCandleState(q, meta, at(9, 9, 1))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		event   time.Time
		session string
		want    time.Time
		end     time.Time
		ok      bool
	}{
		{at(9, 9, 12), "pre", at(9, 9, 0), at(9, 9, 30), true},
		{at(9, 10, 12), "regular", at(9, 9, 30), at(9, 10, 30), true},
		{at(9, 15, 45), "regular", at(9, 15, 30), at(9, 16, 0), true},
		{at(9, 16, 10), "post", at(9, 16, 0), at(9, 17, 0), true},
		{at(9, 20, 15), "overnight", time.Time{}, time.Time{}, false},
		{at(9, 21, 15), "regular", at(9, 21, 0), at(9, 22, 0), true},
	} {
		open, _, ok := s.tradeBucket(BatchTrade{Session: c.session, EventAt: c.event.UnixMilli()})
		if ok != c.ok || ok && (open != c.want.UnixMilli() || !s.bucketClose(open).Equal(c.end)) {
			t.Fatal(c, open, ok)
		}
	}
	s.q.Session = "regular"
	if _, _, ok := s.tradeBucket(BatchTrade{Session: "pre", EventAt: at(9, 8, 0).UnixMilli()}); ok {
		t.Fatal("RTH accepted ETH")
	}
	if _, _, ok := s.tradeBucket(BatchTrade{Session: "regular", EventAt: at(9, 21, 15).UnixMilli()}); ok {
		t.Fatal("RTH accepted mis-tagged overnight")
	}
}

func TestDesktopCandleTradingDateCutover(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		day, hour int
		want      string
	}{
		{3, 20, "2026-12-04"},
		{9, 20, "2026-12-09"},
		{9, 21, "2026-12-10"},
	} {
		if got := candleTradingDate("all", time.Date(2026, 12, c.day, c.hour, 30, 0, 0, loc)); got != c.want {
			t.Fatal(c, got)
		}
	}
}
