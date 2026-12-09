package native

import (
	"context"

	"github.com/One-Piecs/longbridge-hub/v3/internal/marketcontract"
)

// StreamHistoryRevisions reads one bounded durable page at a time. The
// callback returning nil acknowledges only this connection, not a server
// checkpoint. Persist the last applied cursor yourself. A callback must
// honor its context and may not wait for Engine.Close/Wait. An empty page
// is a heartbeat; expiration requires a new snapshot. No queue or goroutine
// is created by this facade. Normal page-cap or deadline completion returns
// nil; caller/owner cancellation returns its context error.
func (e *Engine) StreamHistoryRevisions(ctx context.Context, q HistoryDataset, after *RevisionCursor, consume func(context.Context, RevisionPage) error) error {
	if consume == nil {
		return ErrInvalid
	}
	s, finish, err := e.borrow(ctx, false)
	if err != nil {
		return err
	}
	defer finish()
	if s.HistoryService == nil {
		return ErrUnsupported
	}
	d, err := e.series(q)
	if err != nil {
		return err
	}
	if after != nil {
		copy := *after
		after = &copy
	}
	life, release, err := s.HistoryService.BeginRevisionStream(ctx)
	if err != nil {
		return err
	}
	defer release()
	call, cancel := context.WithTimeout(life, marketcontract.RevisionLifetime)
	defer cancel()
	ended := func(err error) error {
		if life.Err() != nil {
			return life.Err()
		}
		if call.Err() != nil {
			return nil
		}
		return err
	}
	for i := 0; i < marketcontract.RevisionMaxPages; i++ {
		if err = call.Err(); err != nil {
			return ended(err)
		}
		v, err := s.HistoryService.ReadEvents(call, d, after, marketcontract.RevisionPageLimit)
		if err != nil {
			return ended(err)
		}
		if err = marketcontract.ValidateEventPage(d, after, marketcontract.RevisionPageLimit, v); err != nil {
			return err
		}
		if err = call.Err(); err != nil {
			return ended(err)
		}
		next := v.Cursor // copy before user code can alter the page
		if err = consume(call, v); err != nil {
			return err
		}
		after = &next
		if i+1 == marketcontract.RevisionMaxPages {
			return ended(nil)
		}
		if err = marketcontract.WaitRevision(call, v.More, marketcontract.RevisionPoll); err != nil {
			return ended(err)
		}
	}
	return ended(nil)
}
