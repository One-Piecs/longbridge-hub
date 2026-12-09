package historyapi

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
	"github.com/gorilla/websocket"
)

const wsAckTimeout = 5 * time.Second

type websocketPeer struct {
	ctx  context.Context
	conn *websocket.Conn
}

func (p websocketPeer) deadline(timeout time.Duration) time.Time {
	end := time.Now().Add(timeout)
	if limit, ok := p.ctx.Deadline(); ok && limit.Before(end) {
		return limit
	}
	return end
}
func (p websocketPeer) Send(m revisionMessage) error {
	if err := p.ctx.Err(); err != nil {
		return err
	}
	if err := p.conn.SetWriteDeadline(p.deadline(streamWriteTimeout)); err != nil {
		return err
	}
	return p.conn.WriteJSON(m)
}
func (p websocketPeer) Ack() (string, error) {
	if err := p.conn.SetReadDeadline(p.deadline(wsAckTimeout)); err != nil {
		return "", err
	}
	kind, raw, err := p.conn.ReadMessage()
	if err != nil {
		return "", err
	}
	if kind != websocket.TextMessage {
		return "", errors.New("expected text ACK")
	}
	return string(raw), nil
}

// Native authenticated clients only. Each upgraded connection owns one fixed
// dataset and one sequential ACK state machine, without a producer queue.
func revisionWSHandler(reader Reader, c Config, poll, lifetime time.Duration, maxClients, maxPages int) http.HandlerFunc {
	slots := make(chan struct{}, maxClients)
	upgrader := websocket.Upgrader{
		HandshakeTimeout: 2 * time.Second,
		ReadBufferSize:   1024,
		WriteBufferSize:  4096,
		Subprotocols:     []string{revisionWSProtocol},
		CheckOrigin:      func(r *http.Request) bool { return len(r.Header.Values("Origin")) == 0 },
		Error: func(w http.ResponseWriter, _ *http.Request, status int, _ error) {
			fail(w, status, "websocket_upgrade_failed")
		},
	}
	return func(w http.ResponseWriter, r *http.Request) {
		if len(r.Header.Values("Origin")) != 0 {
			fail(w, 403, "origin_forbidden")
			return
		}
		if !websocket.IsWebSocketUpgrade(r) || len(r.Header.Values("Sec-WebSocket-Protocol")) != 1 || r.Header.Get("Sec-WebSocket-Protocol") != revisionWSProtocol {
			fail(w, 400, "websocket_upgrade_required")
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
		v, err := cr.ReadEvents(ctx, d, after, streamPageLimit)
		var page wireEventPage
		if err == nil {
			page, err = checkedEventPage(d, after, streamPageLimit, v)
		}
		if err == nil {
			err = ctx.Err()
		}
		if err != nil {
			status, code := revisionError(err)
			fail(w, status, code)
			return
		}
		conn, err := upgrader.Upgrade(w, r, http.Header{"Cache-Control": {"no-store"}})
		if err != nil {
			return
		}
		defer conn.Close()
		// Hijacked connections are not tracked by http.Server.Shutdown. Bind
		// their socket lifetime to the owner request context and absolute cap.
		stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
		defer stop()
		conn.SetReadLimit(160)
		peer := websocketPeer{ctx, conn}
		runRevisionSession(ctx, cr, d, v, page, peer, poll, maxPages)
		_ = conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), peer.deadline(streamWriteTimeout))
	}
}
