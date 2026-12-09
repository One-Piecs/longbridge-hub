package engine

import (
	"context"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

// HistoryService is the typed history boundary. All facades over a History
// share its admission, persistent budget, store and coalescer. HTTP-specific
// range, wire and authentication rules remain in the adapter.
type HistoryService struct {
	h                    *History
	source, scope, basis string
}

func NewHistoryService(h *History, source, scope, basis string) (*HistoryService, error) {
	if h == nil || h.admission == nil || source == "" || len(source) > 64 || scope == "" || len(scope) > 128 || basis == "" || len(basis) > 128 || scope != h.guard.Scope {
		return nil, hub.ErrInvalid
	}
	return &HistoryService{h: h, source: source, scope: scope, basis: basis}, nil
}

func (s *HistoryService) valid(d storage.Dataset) bool {
	if d.Source != s.source || d.Scope != s.scope || d.Basis != s.basis {
		return false
	}
	_, err := d.Key()
	return err == nil
}

func historyCall[T any](s *HistoryService, ctx context.Context, d storage.Dataset, call func(context.Context) (T, error)) (T, error) {
	if !s.valid(d) {
		var zero T
		return zero, hub.ErrInvalid
	}
	return admittedCall(s.h.admission, ctx, call)
}

func (s *HistoryService) View(ctx context.Context, d storage.Dataset, i storage.Interval, limit int) (storage.CacheView, error) {
	return historyCall(s, ctx, d, func(ctx context.Context) (storage.CacheView, error) { return s.h.store.View(ctx, d, i, limit) })
}
func (s *HistoryService) Coverage(ctx context.Context, d storage.Dataset, i storage.Interval) ([]storage.CoverageRange, error) {
	return historyCall(s, ctx, d, func(ctx context.Context) ([]storage.CoverageRange, error) { return s.h.store.Coverage(ctx, d, i) })
}
func (s *HistoryService) ReadSnapshot(ctx context.Context, d storage.Dataset, i storage.Interval, limit int, pin *storage.SnapshotCursor) (storage.SnapshotPage, error) {
	return historyCall(s, ctx, d, func(ctx context.Context) (storage.SnapshotPage, error) {
		return s.h.store.ReadSnapshot(ctx, d, i, limit, pin)
	})
}
func (s *HistoryService) ReadEvents(ctx context.Context, d storage.Dataset, after *storage.EventCursor, limit int) (storage.EventPage, error) {
	return historyCall(s, ctx, d, func(ctx context.Context) (storage.EventPage, error) {
		return s.h.store.ReadEvents(ctx, d, after, limit)
	})
}
func (s *HistoryService) RepairsForDataset(ctx context.Context, d storage.Dataset, after int64, limit int) (storage.RepairPage, error) {
	return historyCall(s, ctx, d, func(ctx context.Context) (storage.RepairPage, error) {
		return s.h.store.RepairsForDataset(ctx, d, after, limit)
	})
}
func (s *HistoryService) Fill(ctx context.Context, d storage.Dataset, i storage.Interval) (historysync.Result, error) {
	return s.FillWithPriority(ctx, d, i, 0, historysync.PriorityInteractive)
}
func (s *HistoryService) FillWithMaxAge(ctx context.Context, d storage.Dataset, i storage.Interval, age time.Duration) (historysync.Result, error) {
	return s.FillWithPriority(ctx, d, i, age, historysync.PriorityInteractive)
}
func (s *HistoryService) FillWithPriority(ctx context.Context, d storage.Dataset, i storage.Interval, age time.Duration, p historysync.Priority) (historysync.Result, error) {
	return historyCall(s, ctx, d, func(ctx context.Context) (historysync.Result, error) {
		return s.h.flights.FillWithPriority(ctx, d, i, age, p)
	})
}
func (s *HistoryService) Budget(ctx context.Context) (storage.BudgetView, error) {
	return s.h.Budget(ctx)
}

// These diagnostics only read in-memory counters. They do not access SQLite
// or the provider and remain safe after Close.
func (s *HistoryService) Stats() historysync.FlightStats         { return s.h.flights.Stats() }
func (s *HistoryService) ViewCacheStats() storage.ViewCacheStats { return s.h.store.ViewCacheStats() }

// BeginRevisionStream binds the entire consumption session (including idle
// waits and callbacks) to History lifetime. All facades share eight slots.
func (s *HistoryService) BeginRevisionStream(parent context.Context) (context.Context, func(), error) {
	ctx, finish, err := s.h.admission.enter(parent)
	if err != nil {
		return nil, nil, err
	}
	select {
	case s.h.revisionSlots <- struct{}{}:
		return ctx, func() { <-s.h.revisionSlots; finish() }, nil
	default:
		finish()
		return nil, nil, hub.ErrCapacity
	}
}
