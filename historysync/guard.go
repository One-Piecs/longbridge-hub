package historysync

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

var (
	ErrRateLimited  = errors.New("local history request rate limit reached")
	ErrSymbolBudget = errors.New("local history symbol budget exhausted")
)

// GuardConfig is an explicit owner-defined safety budget, not a provider quota.
// One instance is shared by all history callers in the same owner/scope.
type GuardConfig struct {
	Scope       string
	MaxRequests int
	Window      time.Duration
	MaxSymbols  int
}

// RateLimitError reports the earliest time a locally limited call can retry.
type RateLimitError struct{ RetryAfter time.Duration }

func (e *RateLimitError) Error() string { return ErrRateLimited.Error() }
func (e *RateLimitError) Unwrap() error { return ErrRateLimited }

// GuardedSource counts admitted source calls, including failed ones, and unique
// canonical symbols over its lifetime. It never guesses the account's remaining
// monthly quota or the number of RPCs performed inside the SDK. No auto-reset,
// retry or blocking queue; Engine retains progress when admission is denied.
type GuardedSource struct {
	source  Source
	cfg     GuardConfig
	mu      sync.Mutex
	now     func() time.Time
	last    time.Time
	calls   []time.Time
	symbols map[string]struct{}
	ledger  BudgetLedger
}

func NewGuardedSource(source Source, cfg GuardConfig) (*GuardedSource, error) {
	if source == nil || cfg.Scope == "" || len(cfg.Scope) > 128 || cfg.MaxRequests < 1 || cfg.MaxRequests > 10000 || cfg.Window <= 0 || cfg.MaxSymbols < 1 || cfg.MaxSymbols > 100000 {
		return nil, hub.ErrInvalid
	}
	return &GuardedSource{source: source, cfg: cfg, now: time.Now, calls: make([]time.Time, 0, cfg.MaxRequests), symbols: make(map[string]struct{})}, nil
}

// BudgetLedger atomically reserves local admission before the provider is called.
type BudgetLedger interface {
	AdmitHistory(context.Context, storage.HistoryBudget, string, time.Time) (storage.BudgetAdmission, error)
}

// NewPersistentGuardedSource never falls back to memory on ledger failure.
func NewPersistentGuardedSource(source Source, cfg GuardConfig, ledger BudgetLedger) (*GuardedSource, error) {
	if ledger == nil || (storage.HistoryBudget(cfg)).Validate() != nil {
		return nil, hub.ErrInvalid
	}
	g, err := NewGuardedSource(source, cfg)
	if err != nil {
		return nil, err
	}
	g.ledger = ledger
	return g, nil
}

func (g *GuardedSource) FetchPage(ctx context.Context, d storage.Dataset, want storage.Interval, limit int) (Page, error) {
	if _, err := d.Key(); err != nil {
		return Page{}, err
	}
	if _, err := storage.MissingRanges(want, nil); err != nil || limit < 1 || limit > 1000 {
		return Page{}, hub.ErrInvalid
	}
	if d.Scope != g.cfg.Scope {
		return Page{}, hub.ErrUnsupported
	}
	symbol, _ := hub.Normalize(d.Symbol)
	if err := g.admit(ctx, symbol); err != nil {
		return Page{}, err
	}
	// Admission stays charged even if cancellation races with dispatch or the
	// provider fails: an upstream request might already have been received.
	return g.source.FetchPage(ctx, d, want, limit)
}

func (g *GuardedSource) admit(ctx context.Context, symbol string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	now := g.now()
	if g.ledger != nil {
		decision, err := g.ledger.AdmitHistory(ctx, storage.HistoryBudget(g.cfg), symbol, now)
		if err != nil {
			return err
		}
		if decision.Allowed {
			return nil
		}
		if decision.SymbolExhausted {
			return ErrSymbolBudget
		}
		if decision.RetryAfter > 0 {
			return &RateLimitError{RetryAfter: decision.RetryAfter}
		}
		return errors.New("invalid history budget admission")
	}
	// Keep elapsed-time accounting conservative if a test/injected clock moves
	// backwards. Real time.Now values also carry monotonic clock readings.
	if now.Before(g.last) {
		now = g.last
	}
	g.last = now
	first := 0
	for first < len(g.calls) && now.Sub(g.calls[first]) >= g.cfg.Window {
		first++
	}
	if first > 0 {
		n := copy(g.calls, g.calls[first:])
		clear(g.calls[n:])
		g.calls = g.calls[:n]
	}
	if _, ok := g.symbols[symbol]; !ok && len(g.symbols) >= g.cfg.MaxSymbols {
		return ErrSymbolBudget
	}
	if len(g.calls) >= g.cfg.MaxRequests {
		return &RateLimitError{RetryAfter: g.cfg.Window - now.Sub(g.calls[0])}
	}
	g.calls = append(g.calls, now)
	g.symbols[symbol] = struct{}{}
	return nil
}

var _ Source = (*GuardedSource)(nil)
