package historyapi

import (
	"context"
	"errors"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

const revisionWSProtocol = "lbh.revisions.v1"

type revisionMessage struct {
	Type  string         `json:"type"`
	Page  *wireEventPage `json:"page,omitempty"`
	Error string         `json:"error,omitempty"`
}

type revisionPeer interface {
	Send(revisionMessage) error
	Ack() (string, error)
}

func revisionError(err error) (int, string) {
	switch {
	case errors.Is(err, storage.ErrCursorExpired):
		return 409, "resync_required"
	case errors.Is(err, storage.ErrCursor):
		return 409, "cursor_unavailable"
	default:
		return 503, "cursor_read_failed"
	}
}

// A single page is outstanding. Only the exact cursor echoed by this peer
// advances this connection. ACKs are not durable server-side checkpoints.
func runRevisionSession(ctx context.Context, cr cursorReader, d storage.Dataset, v storage.EventPage, page wireEventPage, peer revisionPeer, poll time.Duration, maxPages int) {
	for i := 0; i < maxPages && ctx.Err() == nil; i++ {
		if err := peer.Send(revisionMessage{Type: "revisions", Page: &page}); err != nil {
			return
		}
		ack, err := peer.Ack()
		if err != nil || ctx.Err() != nil {
			return
		}
		if ack != page.Cursor {
			_ = peer.Send(revisionMessage{Type: "error", Error: "invalid_ack"})
			return
		}
		if i+1 == maxPages {
			return
		}
		if !v.More {
			timer := time.NewTimer(poll)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
		if ctx.Err() != nil {
			return
		}
		after := v.Cursor
		v, err = cr.ReadEvents(ctx, d, &after, streamPageLimit)
		if err == nil {
			page, err = checkedEventPage(d, &after, streamPageLimit, v)
		}
		if err != nil {
			_, code := revisionError(err)
			_ = peer.Send(revisionMessage{Type: "error", Error: code})
			return
		}
	}
}
