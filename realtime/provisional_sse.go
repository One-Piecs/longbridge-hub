package realtime

import (
	"context"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

const provisionalSSELifetime = 4 * time.Minute
const provisionalSSEFrames = 240

// Owner-created, read-only local SSE. One concurrent reader per handler,
// bounded full frames, no resume cursor and no upstream subscription.
// Neither this nor the HTTP snapshot handler is mounted in production.
func NewProvisionalSSEHandler(b *BatchHandoff, id, token string, clock func() time.Time) (http.Handler, error) {
	return newProvisionalSSEHandler(b, id, token, clock, time.Second, provisionalSSELifetime, provisionalSSEFrames)
}
func newProvisionalSSEHandler(b *BatchHandoff, id, token string, clock func() time.Time, interval, lifetime time.Duration, maxFrames int) (http.Handler, error) {
	return newOwnedProvisionalSSEHandler(b, id, token, clock, interval, lifetime, maxFrames, nil)
}
func newOwnedProvisionalSSEHandler(b *BatchHandoff, id, token string, clock func() time.Time, interval, lifetime time.Duration, maxFrames int, revoked <-chan struct{}) (http.Handler, error) {
	raw, e := hex.DecodeString(id)
	if b == nil || e != nil || len(raw) != 16 || hex.EncodeToString(raw) != id || len(token) < 16 || clock == nil || interval <= 0 || lifetime <= 0 || maxFrames < 1 || maxFrames > provisionalSSEFrames {
		return nil, hub.ErrInvalid
	}
	slot := make(chan struct{}, 1)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
			w.WriteHeader(401)
			return
		}
		if r.URL.Path != "/v3/provisional-minute/events" {
			w.WriteHeader(404)
			return
		}
		if r.Method != "GET" {
			w.Header().Set("Allow", "GET")
			w.WriteHeader(405)
			return
		}
		q, e := url.ParseQuery(r.URL.RawQuery)
		if e != nil || len(q) != 1 || len(q["symbol"]) != 1 || q.Get("symbol") != b.symbol || r.Header.Get("Last-Event-ID") != "" {
			w.WriteHeader(400)
			return
		}
		if _, ok := w.(http.Flusher); !ok {
			w.WriteHeader(501)
			return
		}
		select {
		case slot <- struct{}{}:
			defer func() { <-slot }()
		default:
			w.WriteHeader(429)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), lifetime)
		defer cancel()
		tick := time.NewTicker(interval)
		defer tick.Stop()
		w.Header().Set("Content-Type", "text/event-stream")
		rc := http.NewResponseController(w)
		for i := 1; i <= maxFrames; i++ {
			if ctx.Err() != nil {
				return
			}
			v := provisionalEnvelope(b, id, clock())
			raw, e := json.Marshal(v)
			if e != nil || len(raw) > 128<<10 {
				return
			}
			if e = rc.SetWriteDeadline(time.Now().Add(5 * time.Second)); e != nil {
				return
			}
			if _, e = fmt.Fprintf(w, "id: %d\nevent: provisional\ndata: %s\n\n", i, raw); e != nil {
				return
			}
			if e = rc.Flush(); e != nil {
				return
			}
			_ = rc.SetWriteDeadline(time.Time{})
			if v.Status == "revoked" || i == maxFrames {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-revoked:
			case <-tick.C:
			}
		}
	}), nil
}
