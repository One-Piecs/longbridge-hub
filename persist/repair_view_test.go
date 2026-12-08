package persist

import (
	"context"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestRepairsForDatasetPageIsolation(t *testing.T) {
	ctx := context.Background()
	s, _ := openStore(t)
	d, i, now := repairFixture()
	a, e := s.EnqueueRepair(ctx, d, i, storage.RepairDisconnect, now)
	if e != nil {
		t.Fatal(e)
	}
	other := d
	other.Scope = "other"
	if _, e = s.EnqueueRepair(ctx, other, i, storage.RepairDisconnect, now); e != nil {
		t.Fatal(e)
	}
	b, e := s.EnqueueRepair(ctx, d, storage.Interval{Start: i.End, End: i.End + 60000}, storage.RepairLateTrade, now)
	if e != nil {
		t.Fatal(e)
	}
	d.Symbol = "AAPL.US"
	v, e := s.RepairsForDataset(ctx, d, 0, 1)
	if e != nil || len(v.Tasks) != 1 || v.Tasks[0].ID != a.ID || v.NextAfter == nil || *v.NextAfter != a.ID {
		t.Fatal(v, e)
	}
	v, e = s.RepairsForDataset(ctx, d, *v.NextAfter, 1)
	if e != nil || len(v.Tasks) != 1 || v.Tasks[0].ID != b.ID || v.NextAfter != nil {
		t.Fatal(v, e)
	}
	v, e = s.RepairsForDataset(ctx, d, b.ID, 1)
	if e != nil || len(v.Tasks) != 0 || v.NextAfter != nil {
		t.Fatal(v, e)
	}
	v, e = s.RepairsForDataset(ctx, other, 0, 10)
	if e != nil || len(v.Tasks) != 1 || v.Tasks[0].Dataset.Scope != "other" {
		t.Fatal(v, e)
	}
	// Reading cannot reserve quota, dispatch a claim, or alter generation.
	rows, e := s.Repairs(ctx, 0, 10)
	if e != nil || len(rows) != 3 {
		t.Fatal(rows, e)
	}
	for _, r := range rows {
		if r.Attempts != 0 || r.Generation != 1 || r.Status != storage.RepairPending {
			t.Fatal(r)
		}
	}
	q, e := s.HistoryBudgetView(ctx, storage.HistoryBudget{Scope: d.Scope, MaxRequests: 1, MaxSymbols: 1, Window: time.Second}, now)
	if e != nil || q.RequestsUsed != 0 || q.SymbolsUsed != 0 {
		t.Fatal(q, e)
	}
}
