package storage

import (
	"context"
	"errors"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

// HistoryBudget is an owner-configured local safety policy, not vendor quota.
// A scope's window is fixed after first admission; caps may change.
type HistoryBudget struct {
	Scope       string
	MaxRequests int
	Window      time.Duration
	MaxSymbols  int
}

func (b HistoryBudget) Validate() error {
	if b.Scope == "" || len(b.Scope) > 128 || b.MaxRequests < 1 || b.MaxRequests > 10000 || b.MaxSymbols < 1 || b.MaxSymbols > 100000 || b.Window < time.Millisecond || b.Window > 24*time.Hour || b.Window%time.Millisecond != 0 {
		return hub.ErrInvalid
	}
	return nil
}

var ErrBudgetWindowChanged = errors.New("persistent history budget window differs from recorded policy")

type BudgetAdmission struct {
	Allowed         bool
	SymbolExhausted bool
	RetryAfter      time.Duration
}

// AdmitHistory reserves one attempt before dispatch. Failed or ambiguous calls
// remain charged. Scope is chosen by the owner; symbols are canonicalized.
// Only a committed reservation grants permission to contact the source.
func (s *Store) AdmitHistory(ctx context.Context, b HistoryBudget, symbol string, now time.Time) (BudgetAdmission, error) {
	var out BudgetAdmission
	if err := b.Validate(); err != nil {
		return out, err
	}
	symbol, err := hub.Normalize(symbol)
	if err != nil {
		return out, err
	}
	ms := now.UnixMilli()
	if ms <= 0 {
		return out, hub.ErrInvalid
	}
	window := b.Window.Milliseconds()
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "INSERT OR IGNORE INTO history_budget(scope,window_ms,last_at) VALUES(?,?,?)", b.Scope, window, ms); err != nil {
		return out, err
	}
	var recorded, last int64
	if err = tx.QueryRowContext(ctx, "SELECT window_ms,last_at FROM history_budget WHERE scope=?", b.Scope).Scan(&recorded, &last); err != nil {
		return out, err
	}
	if recorded != window {
		return out, ErrBudgetWindowChanged
	}
	// Fail closed during wall-clock rollback across process restarts. Clamping
	// alone would allow new admissions at a frozen logical time.
	if ms < last {
		return out, errors.New("history budget clock precedes last admission")
	}
	if _, err = tx.ExecContext(ctx, "DELETE FROM history_budget_attempts WHERE scope=? AND admitted_at<=?", b.Scope, ms-window); err != nil {
		return out, err
	}
	var seen, count int
	if err = tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM history_budget_symbols WHERE scope=? AND symbol=?", b.Scope, symbol).Scan(&seen); err != nil {
		return out, err
	}
	if seen == 0 {
		if err = tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM history_budget_symbols WHERE scope=?", b.Scope).Scan(&count); err != nil {
			return out, err
		}
		if count >= b.MaxSymbols {
			return BudgetAdmission{SymbolExhausted: true}, nil
		}
	}
	if err = tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM history_budget_attempts WHERE scope=?", b.Scope).Scan(&count); err != nil {
		return out, err
	}
	if count >= b.MaxRequests {
		var at int64
		// If an owner reduced the cap, wait for enough prior attempts to expire.
		if err = tx.QueryRowContext(ctx, "SELECT admitted_at FROM history_budget_attempts WHERE scope=? ORDER BY admitted_at,id LIMIT 1 OFFSET ?", b.Scope, count-b.MaxRequests).Scan(&at); err != nil {
			return out, err
		}
		return BudgetAdmission{RetryAfter: time.Duration(window-(ms-at)) * time.Millisecond}, nil
	}
	if _, err = tx.ExecContext(ctx, "INSERT OR IGNORE INTO history_budget_symbols(scope,symbol) VALUES(?,?)", b.Scope, symbol); err != nil {
		return out, err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO history_budget_attempts(scope,admitted_at) VALUES(?,?)", b.Scope, ms); err != nil {
		return out, err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE history_budget SET last_at=? WHERE scope=?", ms, b.Scope); err != nil {
		return out, err
	}
	if err = tx.Commit(); err != nil {
		return out, err
	}
	return BudgetAdmission{Allowed: true}, nil
}
