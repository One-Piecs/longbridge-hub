package historysync

import (
	"context"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/calendar"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestMinuteRunnerBounded(t *testing.T) {
	cal, e := calendar.New(calendar.Snapshot{Version: "fixture", Market: calendar.US, Zone: "America/New_York", From: "2026-12-01", To: "2026-12-04", TradeDays: []string{"2026-12-01"}, Periods: []calendar.PeriodSpec{{Begin: "09:30", End: "16:00", Session: "regular"}}})
	if e != nil {
		t.Fatal(e)
	}
	d := storage.Dataset{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Source: "longbridge", Scope: "fixture", Basis: "date-v1"}
	now := time.Date(2026, 12, 1, 14, 31, 20, 0, time.UTC)
	calls := 0
	r, e := NewMinuteRunner(MinuteRunnerConfig{Targets: []MinuteRefreshTarget{{d, cal}}, Interval: 15 * time.Second, MaxBatches: 4}, minuteRefreshFake(func(_ context.Context, got storage.Dataset, i storage.Interval, a time.Duration, p Priority) (Result, error) {
		calls++
		if got != d || i.End != now.UnixMilli() || a != 0 || p != PriorityPrefetch {
			t.Fatal(got, i, a, p)
		}
		if calls == 2 {
			return Result{}, ErrRateLimited
		}
		return Result{}, nil
	}))
	if e != nil {
		t.Fatal(e)
	}
	r.now = func() time.Time { return now }
	r.wait = func(context.Context, time.Duration) error { now = now.Add(15 * time.Second); return nil }
	if e = r.Run(context.Background()); e != nil {
		t.Fatal(e)
	}
	s := r.Status()
	if calls != 4 || s.Batches != 4 || s.Attempts != 4 || s.Succeeded != 3 || s.BudgetDenied != 1 || s.Failed != 1 || !s.Finished || s.Running {
		t.Fatal(s)
	}
	if r.Run(context.Background()) == nil {
		t.Fatal("restarted")
	}
}
func TestMinuteRunnerCancellationAndClosedDay(t *testing.T) {
	cal, e := calendar.New(calendar.Snapshot{Version: "fixture", Market: calendar.US, Zone: "America/New_York", From: "2026-12-01", To: "2026-12-04", TradeDays: []string{"2026-12-01"}, Periods: []calendar.PeriodSpec{{Begin: "09:30", End: "16:00", Session: "regular"}}})
	if e != nil {
		t.Fatal(e)
	}
	d := storage.Dataset{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Source: "longbridge", Scope: "fixture", Basis: "date-v1"}
	r, e := NewMinuteRunner(MinuteRunnerConfig{Targets: []MinuteRefreshTarget{{d, cal}}, Interval: 15 * time.Second, MaxBatches: 3}, minuteRefreshFake(func(context.Context, storage.Dataset, storage.Interval, time.Duration, Priority) (Result, error) {
		t.Fatal("unexpected call")
		return Result{}, nil
	}))
	if e != nil {
		t.Fatal(e)
	}
	r.now = func() time.Time { return time.Date(2026, 12, 2, 15, 0, 0, 0, time.UTC) }
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r.wait = func(ctx context.Context, _ time.Duration) error { cancel(); return ctx.Err() }
	if e = r.Run(ctx); e != context.Canceled {
		t.Fatal(e)
	}
	if s := r.Status(); s.Batches != 1 || s.Skipped != 1 || s.Attempts != 0 || !s.Finished {
		t.Fatal(s)
	}
}
