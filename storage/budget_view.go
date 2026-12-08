package storage

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

// BudgetView describes local admission capacity at a single wall-clock sample.
// It is neither a reservation nor a provider entitlement query.
type BudgetView struct {
	Scope               string `json:"scope"`
	AsOf                int64  `json:"as_of"`
	WindowMS            int64  `json:"window_ms"`
	RequestsLimit       int    `json:"requests_limit"`
	RequestsUsed        int    `json:"requests_used"`
	RequestsRemaining   int    `json:"requests_remaining"`
	SymbolsLimit        int    `json:"symbols_limit"`
	SymbolsUsed         int    `json:"symbols_used"`
	NewSymbolsRemaining int    `json:"new_symbols_remaining"`
	RetryAfterMS        int64  `json:"retry_after_ms"`
	LastAt              int64  `json:"last_at,omitempty"`
}

func (s *Store) HistoryBudgetView(ctx context.Context, b HistoryBudget, now time.Time) (BudgetView, error) {
	if err := b.Validate(); err != nil {
		return BudgetView{}, err
	}
	ms := now.UnixMilli()
	if ms <= 0 {
		return BudgetView{}, hub.ErrInvalid
	}
	v := BudgetView{Scope: b.Scope, AsOf: ms, WindowMS: b.Window.Milliseconds(), RequestsLimit: b.MaxRequests, RequestsRemaining: b.MaxRequests, SymbolsLimit: b.MaxSymbols, NewSymbolsRemaining: b.MaxSymbols}
	s.mu.Lock()
	defer s.mu.Unlock()
	var recorded int64
	err := s.db.QueryRowContext(ctx, "SELECT window_ms,last_at FROM history_budget WHERE scope=?", b.Scope).Scan(&recorded, &v.LastAt)
	if errors.Is(err, sql.ErrNoRows) {
		return v, nil
	}
	if err != nil {
		return BudgetView{}, err
	}
	if recorded != v.WindowMS {
		return BudgetView{}, ErrBudgetWindowChanged
	}
	if ms < v.LastAt {
		return BudgetView{}, errors.New("history budget clock precedes last admission")
	}
	if err = s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM history_budget_symbols WHERE scope=?", b.Scope).Scan(&v.SymbolsUsed); err != nil {
		return BudgetView{}, err
	}
	if err = s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM history_budget_attempts WHERE scope=? AND admitted_at>?", b.Scope, ms-v.WindowMS).Scan(&v.RequestsUsed); err != nil {
		return BudgetView{}, err
	}
	v.RequestsRemaining = max(0, b.MaxRequests-v.RequestsUsed)
	v.NewSymbolsRemaining = max(0, b.MaxSymbols-v.SymbolsUsed)
	if v.RequestsRemaining == 0 {
		var at int64
		if err = s.db.QueryRowContext(ctx, "SELECT admitted_at FROM history_budget_attempts WHERE scope=? AND admitted_at>? ORDER BY admitted_at,id LIMIT 1 OFFSET ?", b.Scope, ms-v.WindowMS, v.RequestsUsed-b.MaxRequests).Scan(&at); err != nil {
			return BudgetView{}, err
		}
		v.RetryAfterMS = v.WindowMS - (ms - at)
	}
	return v, nil
}
