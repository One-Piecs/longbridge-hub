package historysync

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

type ledgerFunc func(context.Context, storage.HistoryBudget, string, time.Time) (storage.BudgetAdmission, error)

func (f ledgerFunc) AdmitHistory(c context.Context, b storage.HistoryBudget, s string, n time.Time) (storage.BudgetAdmission, error) {
	return f(c, b, s, n)
}

func TestPersistentGuardFailClosed(t *testing.T) {
	boom := errors.New("ledger failure")
	for _, tc := range []struct {
		name            string
		decision        storage.BudgetAdmission
		ledgerErr, want error
		calls           int
	}{
		{"storage error", storage.BudgetAdmission{}, boom, boom, 0},
		{"denied", storage.BudgetAdmission{RetryAfter: time.Second}, nil, ErrRateLimited, 0},
		{"symbol", storage.BudgetAdmission{SymbolExhausted: true}, nil, ErrSymbolBudget, 0},
		{"allow", storage.BudgetAdmission{Allowed: true}, nil, boom, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			charged, calls := 0, 0
			l := ledgerFunc(func(_ context.Context, b storage.HistoryBudget, s string, _ time.Time) (storage.BudgetAdmission, error) {
				if s != "AAPL.US" || b.Scope != dataset.Scope {
					t.Fatal(s, b)
				}
				charged++
				return tc.decision, tc.ledgerErr
			})
			g, err := NewPersistentGuardedSource(fetchFunc(func(context.Context, storage.Dataset, storage.Interval, int) (Page, error) {
				calls++
				if charged != 1 {
					t.Fatal("dispatch before reservation")
				}
				return Page{}, boom
			}), GuardConfig{Scope: dataset.Scope, MaxRequests: 1, Window: time.Second, MaxSymbols: 1}, l)
			if err != nil {
				t.Fatal(err)
			}
			d := dataset
			d.Symbol = "US:AAPL"
			if _, err = g.FetchPage(context.Background(), d, interval(10, 20), 1); !errors.Is(err, tc.want) || calls != tc.calls || charged != 1 {
				t.Fatalf("%v calls=%d charged=%d", err, calls, charged)
			}
		})
	}
}
