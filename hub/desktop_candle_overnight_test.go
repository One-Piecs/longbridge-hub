package hub

import (
	"errors"
	"testing"
	"time"
)

func TestDesktopOvernightFallbackCalendar(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 9, 21, 10, 0, 0, loc)
	q := Query{Symbol: "AAPL.US", Period: "1m", Session: "all", Adjustment: "none", Count: 32}
	m := DesktopCandleMetadata{Board: "USMain", From: "2026-12-09", To: "2026-12-10", TradeDays: []string{"2026-12-09", "2026-12-10"}, FetchedAt: at.Add(-30 * time.Minute)}
	s, err := newDesktopCandleState(q, m, at)
	if err != nil {
		t.Fatal(err)
	}
	if !s.overnightActive(at) || s.overnightActive(at.Add(-45*time.Minute)) || s.overnightActive(at.Add(24*time.Hour)) {
		t.Fatal("overnight/calendar/maintenance classification")
	}
	s.q.Session = "regular"
	if s.overnightActive(at) || !errors.Is(ErrDesktopOvernightIdle, ErrUnsupported) {
		t.Fatal("RTH or fallback error classification")
	}
}
