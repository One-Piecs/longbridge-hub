package hub

import (
	"errors"
	"testing"
	"time"
)

func TestForwardDisplayWitness(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 9, 10, 2, 10, 0, loc)
	old := now.AddDate(0, 0, -1).Truncate(time.Minute).UnixMilli()
	closed := now.Add(-2 * time.Minute).Truncate(time.Minute).UnixMilli()
	live := now.Truncate(time.Minute).UnixMilli()
	bar := func(at int64, price string) Bar {
		return Bar{OpenAt: at, Open: price, High: price, Low: price, Close: price}
	}
	raw := Series{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Source: "longbridge", Bars: []Bar{bar(old, "100"), bar(closed, "101.00"), bar(live, "102")}}
	fwd := Series{Symbol: raw.Symbol, Period: raw.Period, Session: raw.Session, Adjustment: "forward", Source: raw.Source, Bars: []Bar{bar(old, "50"), bar(closed, "101"), bar(live, "103")}}
	if err := compareForwardDisplay(raw, fwd, now, nil); err != nil {
		t.Fatal(err)
	}
	fwd.Bars[1].Close = "99"
	if err := compareForwardDisplay(raw, fwd, now, nil); !errors.Is(err, ErrCandleBasis) {
		t.Fatal("different current-day basis admitted", err)
	}
	fwd.Bars[1].Close = "101"
	if err := compareForwardDisplay(raw, fwd, now, []int64{live}); !errors.Is(err, ErrCandleBasis) {
		t.Fatal("unelapsed repair admitted", err)
	}
	if err := compareForwardDisplay(raw, fwd, now.AddDate(0, 0, 1), nil); !errors.Is(err, ErrCandleBasis) {
		t.Fatal("prior-day witness admitted", err)
	}
	if err := compareForwardDisplay(raw, fwd, now, []int64{closed}); err != nil {
		t.Fatal(err)
	}
}
