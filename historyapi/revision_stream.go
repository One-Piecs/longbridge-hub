package historyapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/internal/marketcontract"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

const streamPageLimit = marketcontract.RevisionPageLimit
const streamWriteTimeout = 2 * time.Second

// Each connection consumes only bounded pages from the durable outbox. No
// producer goroutine or in-memory event queue is created. Clients must reconnect
// with their own last successfully applied cursor, not a transport-level ACK.
func revisionStreamHandler(reader Reader, c Config, poll, lifetime time.Duration, maxClients, maxPages int) http.HandlerFunc {
	slots := make(chan struct{}, maxClients)
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			fail(w, 405, "invalid_request")
			return
		}
		q, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil || r.Header.Get("Last-Event-ID") != "" {
			fail(w, 400, "invalid_request")
			return
		}
		for k, v := range q {
			switch k {
			case "symbol", "period", "session", "adjustment", "cursor":
			default:
				fail(w, 400, "invalid_request")
				return
			}
			if len(v) != 1 || v[0] == "" {
				fail(w, 400, "invalid_request")
				return
			}
		}
		d, _, err := (request{Symbol: q.Get("symbol"), Period: q.Get("period"), Session: q.Get("session"), Adjustment: q.Get("adjustment"), To: 1}).dataset(c)
		if err != nil {
			fail(w, 400, "invalid_request")
			return
		}
		var after *storage.EventCursor
		if q.Has("cursor") {
			p, e := parseCursor(q.Get("cursor"), false)
			if e != nil {
				fail(w, 400, "invalid_cursor")
				return
			}
			if !cursorMatches(d, p.EventCursor) {
				fail(w, 409, "cursor_unavailable")
				return
			}
			after = &p.EventCursor
		}
		cr, ok := reader.(cursorReader)
		if !ok {
			fail(w, 501, "cursor_disabled")
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			fail(w, 429, "stream_busy")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), lifetime)
		defer cancel()
		ctx, release, err := revisionLease(ctx, cr)
		if err != nil {
			if errors.Is(err, hub.ErrCapacity) {
				fail(w, 429, "stream_busy")
			} else {
				fail(w, 503, "cursor_read_failed")
			}
			return
		}
		defer release()
		// Validate the first page before sending a streaming success status.
		read := func() (storage.EventPage, wireEventPage, error) {
			v, e := cr.ReadEvents(ctx, d, after, streamPageLimit)
			if e != nil {
				return v, wireEventPage{}, e
			}
			page, e := checkedEventPage(d, after, streamPageLimit, v)
			return v, page, e
		}
		v, page, err := read()
		if err != nil {
			if errors.Is(err, storage.ErrCursorExpired) {
				fail(w, 409, "resync_required")
			} else if errors.Is(err, storage.ErrCursor) {
				fail(w, 409, "cursor_unavailable")
			} else {
				fail(w, 503, "cursor_read_failed")
			}
			return
		}
		rc := http.NewResponseController(w)
		setDeadline := func() error {
			deadline := time.Now().Add(streamWriteTimeout)
			if end, ok := ctx.Deadline(); ok && end.Before(deadline) {
				deadline = end
			}
			return rc.SetWriteDeadline(deadline)
		}
		if ctx.Err() != nil {
			fail(w, 503, "cursor_read_failed")
			return
		}
		if err = setDeadline(); err != nil {
			fail(w, 501, "stream_transport_unsupported")
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Accel-Buffering", "no")
		frame := func(kind string, data any) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			raw, err := json.Marshal(data)
			if err != nil {
				return err
			}
			if err = setDeadline(); err != nil {
				return err
			}
			if _, err = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", kind, raw); err != nil {
				return err
			}
			return rc.Flush()
		}
		// No SSE id field: an automatic Last-Event-ID could skip events the
		// application has not yet applied. Explicit cursor persistence is required.
		sent := 0
		for {
			if sent == 0 || len(v.Events) > 0 {
				if err = frame("revisions", page); err != nil {
					return
				}
				sent++
				if sent >= maxPages {
					return
				}
			} else {
				if err = frame("heartbeat", map[string]string{"cursor": page.Cursor}); err != nil {
					return
				}
			}
			next := v.Cursor
			after = &next
			if marketcontract.WaitRevision(ctx, v.More, poll) != nil {
				return
			}
			v, page, err = read()
			if err != nil {
				code := "cursor_read_failed"
				if errors.Is(err, storage.ErrCursorExpired) {
					code = "resync_required"
				} else if errors.Is(err, storage.ErrCursor) {
					code = "cursor_unavailable"
				}
				_ = frame("error", map[string]string{"error": code})
				return
			}
		}
	}
}

// Production readers share owner-level admission across SSE, WS and Native.
// Keep the local handler slots for compatibility with arbitrary test readers.
func revisionLease(ctx context.Context, r cursorReader) (context.Context, func(), error) {
	if owner, ok := r.(interface {
		BeginRevisionStream(context.Context) (context.Context, func(), error)
	}); ok {
		return owner.BeginRevisionStream(ctx)
	}
	return ctx, func() {}, nil
}
