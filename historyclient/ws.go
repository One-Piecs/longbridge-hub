package historyclient

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/storage"
	"github.com/gorilla/websocket"
)

const wsProtocol = "lbh.revisions.v1"

// Consume resumes the saved checkpoint, or initializes it with a pinned
// snapshot. It retries only reconnectable transport failures and replaces the
// snapshot on explicit cursor expiry. The call is synchronous and bounded;
// ErrSessionBudget means the caller may explicitly schedule another invocation.
func (c *Client) Consume(ctx context.Context, repo CheckpointRepository, d storage.Dataset, want storage.Interval, maxSessions int) (ConsumeStats, error) {
	return c.consume(ctx, repo, d, want, maxSessions, 250*time.Millisecond, c.dialRevision)
}

type wsConnection struct {
	ctx  context.Context
	conn *websocket.Conn
	stop func() bool
}

func (c *Client) dialRevision(ctx context.Context, p Checkpoint) (revisionConnection, error) {
	q := query(p.Dataset)
	q.Del("limit")
	q.Set("cursor", p.Cursor)
	dialer := websocket.Dialer{NetDialContext: (&net.Dialer{Timeout: 2 * time.Second}).DialContext, HandshakeTimeout: 2 * time.Second, Subprotocols: []string{wsProtocol}}
	conn, resp, err := dialer.DialContext(ctx, "ws"+strings.TrimPrefix(c.base, "http")+"/v3/revision-ws?"+q.Encode(), http.Header{"Authorization": {"Bearer " + c.token}})
	if err != nil {
		if resp != nil {
			resp.Body.Close()
			switch resp.StatusCode {
			case 409:
				return nil, ErrResync
			case 429, 503:
				return nil, errReconnect
			default:
				return nil, fmt.Errorf("revision WebSocket HTTP status %d", resp.StatusCode)
			}
		}
		return nil, errReconnect
	}
	if conn.Subprotocol() != wsProtocol {
		conn.Close()
		return nil, ErrProtocol
	}
	conn.SetReadLimit(maxBody)
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	return &wsConnection{ctx, conn, stop}, nil
}
func (p *wsConnection) close() { p.stop(); _ = p.conn.Close() }
func (p *wsConnection) deadline(d time.Duration) time.Time {
	t := time.Now().Add(d)
	if e, ok := p.ctx.Deadline(); ok && e.Before(t) {
		return e
	}
	return t
}
func (p *wsConnection) receive() (eventPage, error) {
	if err := p.conn.SetReadDeadline(p.deadline(8 * time.Second)); err != nil {
		return eventPage{}, errReconnect
	}
	kind, raw, err := p.conn.ReadMessage()
	if err != nil {
		return eventPage{}, errReconnect
	}
	if kind != websocket.TextMessage {
		return eventPage{}, ErrProtocol
	}
	var m struct {
		Type  string     `json:"type"`
		Page  *eventPage `json:"page"`
		Error string     `json:"error"`
	}
	if json.Unmarshal(raw, &m) != nil {
		return eventPage{}, ErrProtocol
	}
	switch m.Type {
	case "revisions":
		if m.Page != nil && m.Error == "" {
			return *m.Page, nil
		}
	case "error":
		if m.Page == nil {
			switch m.Error {
			case "resync_required", "cursor_unavailable":
				return eventPage{}, ErrResync
			case "cursor_read_failed":
				return eventPage{}, errReconnect
			}
		}
	}
	return eventPage{}, ErrProtocol
}
func (p *wsConnection) ack(token string) error {
	if err := p.conn.SetWriteDeadline(p.deadline(2 * time.Second)); err != nil {
		return errReconnect
	}
	if err := p.conn.WriteMessage(websocket.TextMessage, []byte(token)); err != nil {
		return errReconnect
	}
	return nil
}
