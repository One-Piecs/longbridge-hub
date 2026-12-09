package native

import (
	"context"
	"github.com/One-Piecs/longbridge-hub/v3/internal/marketcontract"

	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

type SnapshotCursor = storage.SnapshotCursor
type RevisionCursor = storage.EventCursor
type SnapshotPage = storage.SnapshotPage
type RevisionPage = storage.EventPage
type RepairPage = storage.RepairPage

// HistorySnapshot pins one durable commit. Pass its Cursor with NextFrom
// on subsequent pages. The EventCursor is the snapshot-to-revisions handoff.
func (e *Engine) HistorySnapshot(ctx context.Context, q HistoryQuery, limit int, pin *SnapshotCursor) (SnapshotPage, error) {
	s, finish, err := e.borrow(ctx, false)
	if err != nil {
		return SnapshotPage{}, err
	}
	defer finish()
	if s.HistoryService == nil {
		return SnapshotPage{}, ErrUnsupported
	}
	if limit < 1 || limit > 1000 {
		return SnapshotPage{}, ErrInvalid
	}
	span := marketcontract.SnapshotSpan(q.Period, q.Session, "none")
	d, i, err := e.datasetWithSpan(q, span)
	if err != nil {
		return SnapshotPage{}, err
	}
	return s.HistoryService.ReadSnapshot(ctx, d, i, limit, pin)
}

// HistoryRevisions returns events strictly after the supplied cursor. Nil
// begins at zero, not the latest event. Persist the returned cursor only
// after processing the page. ErrCursorExpired requires a new snapshot.
func (e *Engine) HistoryRevisions(ctx context.Context, q HistoryDataset, after *RevisionCursor, limit int) (RevisionPage, error) {
	s, finish, err := e.borrow(ctx, false)
	if err != nil {
		return RevisionPage{}, err
	}
	defer finish()
	if s.HistoryService == nil {
		return RevisionPage{}, ErrUnsupported
	}
	if limit < 1 || limit > 1000 {
		return RevisionPage{}, ErrInvalid
	}
	d, err := e.series(q)
	if err != nil {
		return RevisionPage{}, err
	}
	v, err := s.HistoryService.ReadEvents(ctx, d, after, limit)
	if err != nil {
		return RevisionPage{}, err
	}
	if err = marketcontract.ValidateEventPage(d, after, limit, v); err != nil {
		return RevisionPage{}, err
	}
	return v, nil
}

// HistoryRepairs is a current diagnostic page, not a durable change cursor.
func (e *Engine) HistoryRepairs(ctx context.Context, q HistoryDataset, after int64, limit int) (RepairPage, error) {
	s, finish, err := e.borrow(ctx, false)
	if err != nil {
		return RepairPage{}, err
	}
	defer finish()
	if s.HistoryService == nil {
		return RepairPage{}, ErrUnsupported
	}
	if after < 0 || limit < 1 || limit > 1000 {
		return RepairPage{}, ErrInvalid
	}
	d, err := e.series(q)
	if err != nil {
		return RepairPage{}, err
	}
	return s.HistoryService.RepairsForDataset(ctx, d, after, limit)
}
