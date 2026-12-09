package persist

import (
	"context"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/calendar"
	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestMinuteGapRecoveryDurableAndBounded(t *testing.T) {
	ctx := context.Background()
	s, path := openStore(t)
	d, _, _ := repairFixture()
	d.Symbol = "AAPL.US"
	cal, e := calendar.New(calendar.Snapshot{Version: "fixture", Market: calendar.US, Zone: "America/New_York", From: "2026-12-01", To: "2026-12-04", TradeDays: []string{"2026-12-01", "2026-12-02"}, HalfDays: []string{"2026-12-02"}, Periods: []calendar.PeriodSpec{{Begin: "09:30", End: "09:33", Session: "regular"}, {Begin: "10:00", End: "10:02", Session: "regular"}}})
	if e != nil {
		t.Fatal(e)
	}
	now := time.Date(2026, 12, 3, 15, 0, 0, 0, time.UTC)
	start := time.Date(2026, 12, 1, 14, 30, 0, 0, time.UTC).UnixMilli()
	if _, e = s.Put(ctx, d, []storage.Observation{obs(start, "11", now.UnixMilli()), obs(start+120000, "11", now.UnixMilli())}); e != nil {
		t.Fatal(e)
	}
	target := historysync.MinuteRefreshTarget{Dataset: d, Calendar: cal}
	calls := 0
	src := syncFixture(func(_ context.Context, d storage.Dataset, i storage.Interval, _ int) (historysync.Page, error) {
		calls++
		return historysync.Page{Dataset: d, Coverage: storage.CoverageRange{Interval: i, Status: storage.CoverageUnknown, Evidence: "fixture"}, Bars: []storage.Observation{obs(i.Start+60000, "11", time.Now().UnixMilli())}}, nil
	})
	engine, e := historysync.New(s, src, historysync.Config{PageSize: 1000, MaxPages: 2, MaxPending: 2})
	if e != nil {
		t.Fatal(e)
	}
	r, e := historysync.NewRepairRunner(s, engine)
	if e != nil {
		t.Fatal(e)
	}
	v, e := historysync.RepairMinuteGapsOnce(ctx, s, r, target, now, false)
	if e != nil || v.Windows != 2 || v.MissingLabels != 3 || v.UnresolvedWindows != 2 || calls != 0 {
		t.Fatal(v, e)
	}
	tasks, e := s.Repairs(ctx, 0, 10)
	if e != nil || len(tasks) != 2 || tasks[0].Generation != 1 {
		t.Fatal(tasks, e)
	}
	again, e := historysync.RepairMinuteGapsOnce(ctx, s, r, target, now, false)
	if e != nil || again.MissingLabels != 3 {
		t.Fatal(again, e)
	}
	tasks, e = s.Repairs(ctx, 0, 10)
	if e != nil || len(tasks) != 2 || tasks[0].Generation != 1 {
		t.Fatal(tasks, e)
	}
	v, e = historysync.RepairMinuteGapsOnce(ctx, s, r, target, now, true)
	if e != nil || !v.Attempted || v.RecoveredLabels != 1 || v.MissingLabels != 2 || calls != 1 {
		t.Fatal(v, e, calls)
	}
	if e = s.Close(); e != nil {
		t.Fatal(e)
	}
	s2, e := Open(path)
	if e != nil {
		t.Fatal(e)
	}
	defer s2.Close()
	tasks, e = s2.Repairs(ctx, 0, 10)
	if e != nil || len(tasks) != 2 || tasks[0].Status != storage.RepairUnverified || tasks[0].Attempts != 1 || tasks[0].Generation != 1 {
		t.Fatal(tasks, e)
	}
	// Recovered rows remain, yet reference coverage is not certified.
	v, e = historysync.RepairMinuteGapsOnce(ctx, s2, nil, target, now, false)
	if e != nil || v.MissingLabels != 2 || v.UnresolvedWindows != 1 {
		t.Fatal(v, e)
	}
}
