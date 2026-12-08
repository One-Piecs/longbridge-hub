package persist

import (
	"context"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
	"testing"
	"time"
)

func TestHistoryBudgetViewDoesNotReserveOrPrune(t *testing.T) {
	ctx := context.Background()
	s, p := openStore(t)
	now := time.Unix(100, 0)
	b := storage.HistoryBudget{Scope: "test", MaxRequests: 2, Window: time.Second, MaxSymbols: 1}
	read := func(at time.Time, used, remaining, symbols int, retry int64) {
		t.Helper()
		v, e := s.HistoryBudgetView(ctx, b, at)
		if e != nil || v.RequestsUsed != used || v.RequestsRemaining != remaining || v.SymbolsUsed != symbols || v.RetryAfterMS != retry {
			t.Fatalf("%+v %v", v, e)
		}
	}
	read(now, 0, 2, 0, 0)
	var rows int
	rawQuery(t, p, "SELECT COUNT(*) FROM history_budget", &rows)
	if rows != 0 {
		t.Fatal(rows)
	}
	for _, at := range []time.Time{now, now.Add(100 * time.Millisecond)} {
		if a, e := s.AdmitHistory(ctx, b, "US:AAPL", at); e != nil || !a.Allowed {
			t.Fatal(a, e)
		}
	}
	read(now.Add(500*time.Millisecond), 2, 0, 1, 500)
	b.MaxRequests = 1
	read(now.Add(time.Second), 1, 0, 1, 100)
	read(now.Add(1100*time.Millisecond), 0, 1, 1, 0)
	rawQuery(t, p, "SELECT COUNT(*) FROM history_budget_attempts", &rows)
	if rows != 2 {
		t.Fatal(rows)
	}
	if _, e := s.HistoryBudgetView(ctx, b, now); e == nil {
		t.Fatal("clock rollback")
	}
	b.Window = 2 * time.Second
	if _, e := s.HistoryBudgetView(ctx, b, now.Add(2*time.Second)); e == nil {
		t.Fatal("window mismatch")
	}
}
