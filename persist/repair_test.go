package persist

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func repairFixture() (storage.Dataset, storage.Interval, time.Time) {
	d := testDataset
	d.Source = "longbridge"
	d.Basis = "date-v1"
	d.Symbol = "US:AAPL"
	d.Period = "1m"
	d.Session = "regular"
	d.Adjustment = "none"
	return d, storage.Interval{Start: 60000, End: 120000}, time.UnixMilli(180000)
}
func TestRepairDurableClaimAndGeneration(t *testing.T) {
	ctx := context.Background()
	s, p := openStore(t)
	d, i, now := repairFixture()
	enqueue := func(s *storage.Store, d storage.Dataset, reason storage.RepairReason, at time.Time) storage.RepairTask {
		t.Helper()
		v, e := s.EnqueueRepair(ctx, d, i, reason, at)
		if e != nil {
			t.Fatal(e)
		}
		return v
	}
	a := enqueue(s, d, storage.RepairDisconnect, now)
	if a.Generation != 1 || a.Status != storage.RepairPending || a.Dataset.Symbol != "AAPL.US" {
		t.Fatal(a)
	}
	d.Symbol = "AAPL.US"
	b := enqueue(s, d, storage.RepairLateTrade, now)
	if b.ID != a.ID || b.Generation != 2 {
		t.Fatal(b)
	}
	claim, e := s.BeginRepair(ctx, a.ID, now)
	if e != nil || claim.Attempts != 1 || claim.Status != storage.RepairRunning {
		t.Fatal(claim, e)
	}
	b = enqueue(s, d, storage.RepairConflict, now.Add(time.Millisecond))
	if b.Generation != 3 || b.Status != storage.RepairRunning {
		t.Fatal(b)
	}
	if _, e = s.BeginRepair(ctx, a.ID, now.Add(time.Millisecond)); !errors.Is(e, storage.ErrRepairClaim) {
		t.Fatal(e)
	}
	if b, e = s.FinishRepair(ctx, claim, true); e != nil || b.Generation != 3 || b.Status != storage.RepairPending {
		t.Fatal(b, e)
	}
	claim, e = s.BeginRepair(ctx, a.ID, now.Add(time.Millisecond))
	if e != nil {
		t.Fatal(e)
	}
	if e = s.Close(); e != nil {
		t.Fatal(e)
	}
	s, e = Open(p)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	rows, e := s.Repairs(ctx, 0, 10)
	if e != nil || len(rows) != 1 || rows[0].Status != storage.RepairInterrupted || rows[0].Attempts != 2 || rows[0].Generation != 3 {
		t.Fatal(rows, e)
	}
	retry, e := s.BeginRepair(ctx, a.ID, now.Add(2*time.Millisecond))
	if e != nil || retry.Attempts != 3 {
		t.Fatal(retry, e)
	}
	if _, e = s.FinishRepair(ctx, claim, true); !errors.Is(e, storage.ErrRepairClaim) {
		t.Fatal(e)
	}
	if b, e = s.FinishRepair(ctx, retry, true); e != nil || b.Status != storage.RepairUnverified {
		t.Fatal(b, e)
	}
	if e = s.AcknowledgeRepair(ctx, b); !errors.Is(e, storage.ErrRepairClaim) {
		t.Fatal(e)
	}
	if _, e = s.PutHistory(ctx, d, nil, storage.CoverageRange{Interval: i, Status: storage.CoverageVerified, Evidence: "synthetic verified"}); e != nil {
		t.Fatal(e)
	}
	retry, e = s.BeginRepair(ctx, a.ID, now.Add(3*time.Millisecond))
	if e != nil {
		t.Fatal(e)
	}
	b, e = s.FinishRepair(ctx, retry, true)
	if e != nil || b.Status != storage.RepairReferenceVerified {
		t.Fatal(b, e)
	}
	if _, e = s.PutHistory(ctx, d, nil, storage.CoverageRange{Interval: i, Status: storage.CoverageGap, Evidence: "synthetic invalidation"}); e != nil {
		t.Fatal(e)
	}
	if e = s.AcknowledgeRepair(ctx, b); !errors.Is(e, storage.ErrRepairUnverified) {
		t.Fatal(e)
	}
	if _, e = s.PutHistory(ctx, d, nil, storage.CoverageRange{Interval: i, Status: storage.CoverageVerified, Evidence: "synthetic proof"}); e != nil {
		t.Fatal(e)
	}
	if e = s.AcknowledgeRepair(ctx, b); e != nil {
		t.Fatal(e)
	}
	b = enqueue(s, d, storage.RepairDisconnect, now.Add(4*time.Millisecond))
	if b.ID <= a.ID {
		t.Fatal(b)
	}
}
func TestRepairRunnerUsesPersistedGuard(t *testing.T) {
	ctx := context.Background()
	s, _ := openStore(t)
	d, i, now := repairFixture()
	task, e := s.EnqueueRepair(ctx, d, i, storage.RepairDisconnect, now)
	if e != nil {
		t.Fatal(e)
	}
	calls := 0
	source := syncFixture(func(_ context.Context, d storage.Dataset, i storage.Interval, _ int) (historysync.Page, error) {
		calls++
		return historysync.Page{Dataset: d, Coverage: storage.CoverageRange{Interval: i, Status: storage.CoverageUnknown, Evidence: "synthetic"}, Bars: []storage.Observation{obs(i.Start, "11", time.Now().UnixMilli())}}, nil
	})
	guard, e := historysync.NewPersistentGuardedSource(source, historysync.GuardConfig{Scope: d.Scope, MaxRequests: 1, Window: 24 * time.Hour, MaxSymbols: 1}, s)
	if e != nil {
		t.Fatal(e)
	}
	engine, e := historysync.New(s, guard, historysync.Config{PageSize: 1000, MaxPages: 2, MaxPending: 2})
	if e != nil {
		t.Fatal(e)
	}
	flights, e := historysync.NewCoalescer(engine, 30*time.Second)
	if e != nil {
		t.Fatal(e)
	}
	defer flights.Close()
	runner, e := historysync.NewRepairRunner(s, flights)
	if e != nil {
		t.Fatal(e)
	}
	got, e := runner.Run(ctx, task.ID)
	if e != nil || got.Task.Status != storage.RepairUnverified || got.Sync.Pages != 1 || calls != 1 {
		t.Fatal(got, e, calls)
	}
	got, e = runner.Run(ctx, task.ID)
	if !errors.Is(e, historysync.ErrRateLimited) || got.Task.Status != storage.RepairFailed || got.Task.Attempts != 2 || calls != 1 {
		t.Fatal(got, e, calls)
	}
	rows, e := s.Repairs(ctx, 0, 10)
	if e != nil || len(rows) != 1 {
		t.Fatal(rows, e)
	}
}
func TestRepairV3MigrationAndQueueBound(t *testing.T) {
	ctx := context.Background()
	p := filepath.Join(t.TempDir(), "market.db")
	db, e := sql.Open("sqlite", p)
	if e != nil {
		t.Fatal(e)
	}
	for _, name := range []string{"schema.sql", "migration_2.sql", "migration_3.sql"} {
		raw, e := os.ReadFile("../storage/" + name)
		if e != nil {
			t.Fatal(e)
		}
		if _, e = db.Exec(string(raw)); e != nil {
			t.Fatal(e)
		}
	}
	d, i, now := repairFixture()
	key, e := d.Key()
	if e != nil {
		t.Fatal(e)
	}
	if _, e = db.Exec("INSERT INTO datasets(identity) VALUES(?)", key); e != nil {
		t.Fatal(e)
	}
	if _, e = db.Exec("INSERT INTO history_budget(scope,window_ms,last_at) VALUES(?,?,?)", d.Scope, 30000, now.UnixMilli()); e != nil {
		t.Fatal(e)
	}
	if e = db.Close(); e != nil {
		t.Fatal(e)
	}
	s, e := Open(p)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	var version, count int
	rawQuery(t, p, "PRAGMA user_version", &version)
	rawQuery(t, p, "SELECT COUNT(*) FROM history_budget", &count)
	if version != 4 || count != 1 {
		t.Fatal(version, count)
	}
	if e = s.Close(); e != nil {
		t.Fatal(e)
	}
	// Seed the exact cap while the Store is closed.
	db, e = sql.Open("sqlite", p)
	if e != nil {
		t.Fatal(e)
	}
	_, e = db.Exec(`WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<?) INSERT INTO repair_tasks(dataset_id,start_at,end_at,reason,generation,raised_at,status) SELECT 1,x*60000,(x+1)*60000,'explicit_gap',1,(x+1)*60000,'pending' FROM n`, storage.MaxRepairTasks)
	db.Close()
	if e != nil {
		t.Fatal(e)
	}
	s, e = Open(p)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	if _, e = s.EnqueueRepair(ctx, d, storage.Interval{Start: 60000 * (storage.MaxRepairTasks + 1), End: 60000 * (storage.MaxRepairTasks + 2)}, storage.RepairDisconnect, time.UnixMilli(60000*(storage.MaxRepairTasks+3))); !errors.Is(e, storage.ErrRepairFull) {
		t.Fatal(e)
	}
	if v, e := s.EnqueueRepair(ctx, d, i, storage.RepairLateTrade, now); e != nil || v.Generation != 2 {
		t.Fatal(v, e)
	}
	rawQuery(t, p, "SELECT COUNT(*) FROM repair_tasks", &count)
	if count != storage.MaxRepairTasks {
		t.Fatal(count)
	}
}

func TestRepairConcurrentClaimAndScope(t *testing.T) {
	ctx := context.Background()
	s, _ := openStore(t)
	d, i, now := repairFixture()
	a, e := s.EnqueueRepair(ctx, d, i, storage.RepairDisconnect, now)
	if e != nil {
		t.Fatal(e)
	}
	d.Scope = "other"
	b, e := s.EnqueueRepair(ctx, d, i, storage.RepairDisconnect, now)
	if e != nil || a.ID == b.ID {
		t.Fatal(a, b, e)
	}
	var wg sync.WaitGroup
	var count atomic.Int32
	for j := 0; j < 20; j++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, e := s.BeginRepair(ctx, a.ID, now); e == nil {
				count.Add(1)
			} else if !errors.Is(e, storage.ErrRepairClaim) {
				t.Error(e)
			}
		}()
	}
	wg.Wait()
	if count.Load() != 1 {
		t.Fatal(count.Load())
	}
	rows, e := s.Repairs(ctx, a.ID, 1)
	if e != nil || len(rows) != 1 || rows[0].ID != b.ID || rows[0].Status != storage.RepairPending {
		t.Fatal(rows, e)
	}
}
