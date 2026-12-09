package historysync

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/calendar"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

type minuteRefreshFake func(context.Context, storage.Dataset, storage.Interval, time.Duration, Priority) (Result, error)

func (f minuteRefreshFake) FillWithPriority(c context.Context, d storage.Dataset, i storage.Interval, a time.Duration, p Priority) (Result, error) {
	return f(c, d, i, a, p)
}
func TestMinuteRefreshPlanAndBudget(t *testing.T) {
	cal, e := calendar.New(calendar.Snapshot{Version: "fixture", Market: calendar.US, Zone: "America/New_York", From: "2026-12-01", To: "2026-12-04", TradeDays: []string{"2026-12-01", "2026-12-02"}, HalfDays: []string{"2026-12-02"}, Periods: []calendar.PeriodSpec{{Begin: "09:30", End: "16:00", Session: "regular"}}})
	if e != nil {
		t.Fatal(e)
	}
	d := storage.Dataset{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Source: "longbridge", Scope: "fixture", Basis: "date-v1"}
	now := time.Date(2026, 12, 1, 14, 31, 20, 0, time.UTC)
	calls := 0
	f := minuteRefreshFake(func(_ context.Context, got storage.Dataset, i storage.Interval, a time.Duration, p Priority) (Result, error) {
		calls++
		if got != d || i.Start != time.Date(2026, 12, 1, 14, 30, 0, 0, time.UTC).UnixMilli() || i.End != now.UnixMilli() || a != 0 || p != PriorityPrefetch {
			t.Fatal(got, i, a, p)
		}
		return Result{}, ErrRateLimited
	})
	r, e := RefreshMinuteOnce(context.Background(), f, MinuteRefreshTarget{d, cal}, now)
	if !r.Attempted || calls != 1 || !errors.Is(e, ErrRateLimited) {
		t.Fatal(r, e, calls)
	}
	for _, v := range []time.Time{time.Date(2026, 12, 1, 14, 29, 0, 0, time.UTC), time.Date(2026, 12, 1, 21, 3, 0, 0, time.UTC), time.Date(2026, 12, 2, 15, 0, 0, 0, time.UTC), time.Date(2026, 12, 3, 15, 0, 0, 0, time.UTC), time.Date(2027, 1, 1, 15, 0, 0, 0, time.UTC)} {
		r, e = RefreshMinuteOnce(context.Background(), f, MinuteRefreshTarget{d, cal}, v)
		if e != nil || r.Attempted || calls != 1 {
			t.Fatal(v, r, e)
		}
	}
	closeAt := time.Date(2026, 12, 1, 21, 0, 0, 0, time.UTC)
	if i, ok, e := MinuteRefreshPlan(d, cal, closeAt.Add(time.Minute)); e != nil || !ok || i.End != closeAt.UnixMilli() {
		t.Fatal(i, ok, e)
	}
}
