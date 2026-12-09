package hub

import (
	"context"
	"errors"
	"testing"
)

func TestDesktopHistoryFlightSharesOnlyIdenticalRequests(t *testing.T) {
	var g desktopHistoryFlights
	key := desktopHistoryKey{query: Query{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "forward", Count: 32}}
	f, leader, err := g.join(key)
	if err != nil || !leader {
		t.Fatal(leader, err)
	}
	waiter, leader, err := g.join(key)
	if err != nil || leader || waiter != f {
		t.Fatal(leader, err)
	}
	other := key
	other.query.Adjustment = "none"
	raw, leader, err := g.join(other)
	if err != nil || !leader || raw == f {
		t.Fatal("different basis was merged", leader, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := waiter.wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	at, confirmed := int64(60000), true
	g.complete(key, f, Series{Bars: []Bar{{CloseAt: &at, Confirmed: &confirmed, Close: "100"}}}, nil)
	a, err := waiter.wait(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	a.Bars[0].Close = "1"
	*a.Bars[0].CloseAt = 1
	*a.Bars[0].Confirmed = false
	b, err := waiter.wait(context.Background())
	if err != nil || b.Bars[0].Close != "100" || *b.Bars[0].CloseAt != 60000 || !*b.Bars[0].Confirmed {
		t.Fatal(b, err)
	}
	next, leader, err := g.join(key)
	if err != nil || !leader || next == f {
		t.Fatal("completed request cached", leader, err)
	}
	g.complete(key, next, Series{}, ErrCapacity)
	g.complete(other, raw, Series{}, nil)
}
