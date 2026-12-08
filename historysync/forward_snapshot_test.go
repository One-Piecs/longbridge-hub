package historysync

import (
	"context"
	"errors"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
	"testing"
	"time"
)

type forwardLedger struct {
	calls int
	allow bool
}

func (l *forwardLedger) AdmitHistory(context.Context, storage.HistoryBudget, string, time.Time) (storage.BudgetAdmission, error) {
	l.calls++
	return storage.BudgetAdmission{Allowed: l.allow, SymbolExhausted: !l.allow}, nil
}
func TestForwardCaptureBoundIdentityAndCausality(t *testing.T) {
	ctx := context.Background()
	loc, _ := time.LoadLocation("America/New_York")
	start := time.Date(2026, 3, 8, 0, 0, 0, 0, loc)
	end := start.AddDate(0, 0, 1)
	want := storage.Interval{Start: start.UnixMilli(), End: end.UnixMilli()}
	now := end.Add(time.Hour)
	calls := 0
	price := "10.000000000000001"
	ledger := &forwardLedger{allow: true}
	cap, err := NewForwardCapture(func(_ context.Context, d storage.Dataset, a, b time.Time) ([]storage.Observation, error) {
		calls++
		if d.Adjustment != "forward" || d.Scope != "fixture" || d.Symbol != "AAPL.US" || !a.Equal(start) || !b.Equal(start) {
			t.Fatal(d, a, b)
		}
		return []storage.Observation{{Bar: hub.Bar{OpenAt: want.Start + 60000, Open: price, High: "12", Low: "9", Close: "11", Volume: 1}, ReceivedAt: now.UnixMilli()}}, nil
	}, GuardConfig{Scope: "fixture", MaxRequests: 10, Window: time.Second, MaxSymbols: 2}, ledger)
	if err != nil {
		t.Fatal(err)
	}
	cap.now = func() time.Time { return now }
	a, err := cap.Capture(ctx, "US:AAPL", "1m", want, 1000)
	if err != nil || a.Validate(now) != nil || calls != 1 || ledger.calls != 1 {
		t.Fatal(a, err, calls, ledger.calls)
	}
	if a.Validate(now.Add(-time.Millisecond)) == nil {
		t.Fatal("future capture")
	}
	b, err := cap.Capture(ctx, "AAPL.US", "1m", want, 1000)
	if err != nil || a.Dataset != b.Dataset {
		t.Fatal(b, err)
	}
	b.Bars[0].Bar.Close = "12"
	if b.Validate(now) == nil {
		t.Fatal("changed content")
	}
	price = "10.1"
	b, err = cap.Capture(ctx, "AAPL.US", "1m", want, 1000)
	if err != nil || a.Dataset == b.Dataset {
		t.Fatal(b, err)
	}
	wide := want
	wide.End = end.AddDate(0, 0, 1).UnixMilli()
	if _, err = cap.Capture(ctx, "AAPL.US", "1m", wide, 1000); !errors.Is(err, hub.ErrUnsupported) || calls != 3 {
		t.Fatal(err, calls)
	}
	ledger.allow = false
	if _, err = cap.Capture(ctx, "AAPL.US", "1m", want, 1000); !errors.Is(err, ErrSymbolBudget) || calls != 3 {
		t.Fatal(err, calls)
	}
}
