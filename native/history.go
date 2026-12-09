package native

import (
	"context"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/internal/marketcontract"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

type HistoryQuery struct {
	Symbol, Period, Session string
	FromMS, ToMS            int64
}
type CacheView = storage.CacheView
type HistoryResult = historysync.Result
type HistoryBudget = storage.BudgetView

// Native preview exposes raw history only. Scope/source/basis are owned by
// Config, not caller-supplied; no bypass of retention or factor policy.
// HistoryDataset identifies the raw series. Owner scope/source/basis cannot
// be supplied by callers, including cursor and factor readers.
type HistoryDataset struct{ Symbol, Period, Session string }

func (e *Engine) series(q HistoryDataset) (storage.Dataset, error) {
	return (marketcontract.Identity{Source: e.opts.Source, Scope: e.opts.Scope, Basis: e.opts.Basis}).Dataset(q.Symbol, q.Period, q.Session, "none")
}
func (e *Engine) dataset(q HistoryQuery) (storage.Dataset, storage.Interval, error) {
	return e.datasetWithSpan(q, marketcontract.MaxSpanMS)
}
func (e *Engine) datasetWithSpan(q HistoryQuery, span int64) (storage.Dataset, storage.Interval, error) {
	d, err := e.series(HistoryDataset{q.Symbol, q.Period, q.Session})
	if err != nil {
		return d, storage.Interval{}, err
	}
	i, err := marketcontract.Range(q.FromMS, q.ToMS, span)
	return d, i, err
}
func (e *Engine) HistoryView(ctx context.Context, q HistoryQuery, limit int) (CacheView, error) {
	s, finish, err := e.borrow(ctx, false)
	if err != nil {
		return CacheView{}, err
	}
	defer finish()
	if s.HistoryService == nil {
		return CacheView{}, ErrUnsupported
	}
	if limit < 1 || limit > 1000 {
		return CacheView{}, ErrInvalid
	}
	d, i, err := e.dataset(q)
	if err != nil {
		return CacheView{}, err
	}
	return s.HistoryService.View(ctx, d, i, limit)
}
func (e *Engine) SyncHistory(ctx context.Context, q HistoryQuery, maxAge time.Duration) (HistoryResult, error) {
	return e.SyncHistoryWithPriority(ctx, q, maxAge, PriorityInteractive)
}
func (e *Engine) HistoryBudget(ctx context.Context) (HistoryBudget, error) {
	s, finish, err := e.borrow(ctx, false)
	if err != nil {
		return HistoryBudget{}, err
	}
	defer finish()
	if s.HistoryService == nil {
		return HistoryBudget{}, ErrUnsupported
	}
	return s.HistoryService.Budget(ctx)
}

type SyncPriority = historysync.Priority

const (
	PriorityInteractive = historysync.PriorityInteractive
	PriorityPrefetch    = historysync.PriorityPrefetch
)

type SyncPlan = marketcontract.SyncPlan

// SyncHistoryWithPriority uses the same 30-second call deadline and
// interactive/prefetch scheduler as the HTTP sync adapter.
func (e *Engine) SyncHistoryWithPriority(ctx context.Context, q HistoryQuery, maxAge time.Duration, p SyncPriority) (HistoryResult, error) {
	s, finish, err := e.borrow(ctx, false)
	if err != nil {
		return HistoryResult{}, err
	}
	defer finish()
	if s.HistoryService == nil {
		return HistoryResult{}, ErrUnsupported
	}
	if maxAge < 0 || maxAge > 24*time.Hour || (p != PriorityInteractive && p != PriorityPrefetch) {
		return HistoryResult{}, ErrInvalid
	}
	d, i, err := e.dataset(q)
	if err != nil {
		return HistoryResult{}, err
	}
	call, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	return s.HistoryService.FillWithPriority(call, d, i, maxAge, p)
}

// HistorySyncPlan is a cache-only sample, not a quota reservation.
func (e *Engine) HistorySyncPlan(ctx context.Context, q HistoryQuery, maxAgeSeconds int64) (SyncPlan, error) {
	s, finish, err := e.borrow(ctx, false)
	if err != nil {
		return SyncPlan{}, err
	}
	defer finish()
	if s.HistoryService == nil {
		return SyncPlan{}, ErrUnsupported
	}
	d, i, err := e.dataset(q)
	if err != nil {
		return SyncPlan{}, err
	}
	return marketcontract.Plan(ctx, s.HistoryService, d, i, maxAgeSeconds, time.Now())
}
