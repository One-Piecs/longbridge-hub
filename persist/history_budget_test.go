package persist

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestHistoryBudgetSurvivesReopen(t *testing.T) {
	ctx := context.Background()
	s, path := openStore(t)
	b := storage.HistoryBudget{Scope: "test", MaxRequests: 2, Window: time.Second, MaxSymbols: 1}
	now := time.Unix(100, 0)
	admit := func(s *storage.Store, symbol string, at time.Time, want storage.BudgetAdmission) {
		t.Helper()
		got, err := s.AdmitHistory(ctx, b, symbol, at)
		if err != nil || got != want {
			t.Fatalf("got %+v %v want %+v", got, err, want)
		}
	}
	yes := storage.BudgetAdmission{Allowed: true}
	admit(s, "US:AAPL", now, yes)
	admit(s, "AAPL.US", now.Add(100*time.Millisecond), yes)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	admit(s, "AAPL.US", now.Add(500*time.Millisecond), storage.BudgetAdmission{RetryAfter: 500 * time.Millisecond})
	admit(s, "700.HK", now.Add(2*time.Second), storage.BudgetAdmission{SymbolExhausted: true})
	if _, err = s.AdmitHistory(ctx, b, "AAPL.US", now); err == nil {
		t.Fatal("clock rollback accepted")
	}
	changed := b
	changed.Window = 2 * time.Second
	if _, err = s.AdmitHistory(ctx, changed, "AAPL.US", now.Add(time.Second)); !errors.Is(err, storage.ErrBudgetWindowChanged) {
		t.Fatal(err)
	}
	b.MaxRequests = 1
	admit(s, "AAPL.US", now.Add(time.Second), storage.BudgetAdmission{RetryAfter: 100 * time.Millisecond})
	admit(s, "AAPL.US", now.Add(1100*time.Millisecond), yes)
	var attempts, symbols, version int
	rawQuery(t, path, "SELECT COUNT(*) FROM history_budget_attempts", &attempts)
	rawQuery(t, path, "SELECT COUNT(*) FROM history_budget_symbols", &symbols)
	rawQuery(t, path, "PRAGMA user_version", &version)
	if attempts != 1 || symbols != 1 || version != 6 {
		t.Fatal(attempts, symbols, version)
	}
}
func TestHistoryBudgetConcurrentAndCancelled(t *testing.T) {
	s, _ := openStore(t)
	b := storage.HistoryBudget{Scope: "test", MaxRequests: 3, Window: time.Minute, MaxSymbols: 1}
	now := time.Unix(100, 0)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.AdmitHistory(ctx, b, "AAPL.US", now); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	var admitted atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, err := s.AdmitHistory(context.Background(), b, "AAPL.US", now)
			if err != nil {
				t.Error(err)
				return
			}
			if got.Allowed {
				admitted.Add(1)
			} else if got.RetryAfter != time.Minute {
				t.Error(got)
			}
		}()
	}
	wg.Wait()
	if admitted.Load() != 3 {
		t.Fatal(admitted.Load())
	}
	b.Scope = "other"
	if got, err := s.AdmitHistory(context.Background(), b, "700.HK", now); err != nil || !got.Allowed {
		t.Fatal(got, err)
	}
}
