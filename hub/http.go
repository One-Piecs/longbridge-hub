package hub

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

func Handler(h *Hub, token string) http.Handler {
	return guardedHandler(h, token, newQuoteGate(DefaultQuotePolicy(), time.Now))
}

func HandlerWithQuotePolicy(h *Hub, token string, p QuotePolicy) (http.Handler, error) {
	if !p.valid() {
		return nil, ErrInvalid
	}
	return guardedHandler(h, token, newQuoteGate(p, time.Now)), nil
}

func guardedHandler(h *Hub, token string, g *quoteGate) http.Handler {
	return HandlerWithQuoteService(newQuoteServiceWithGate(context.Background(), h, g), token)
}

// HandlerWithQuoteService borrows the session's shared admission boundary.
func HandlerWithQuoteService(service *QuoteService, token string) http.Handler {
	h, g := service.hub, service.gate
	m := http.NewServeMux()
	m.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) { write(w, 200, map[string]string{"status": "running"}) })
	m.HandleFunc("GET /v3/status", func(w http.ResponseWriter, r *http.Request) { write(w, 200, h.Status()) })
	m.HandleFunc("GET /v3/quote", func(w http.ResponseWriter, r *http.Request) {
		symbols, e := quoteRequest(r, g.policy.MaxSymbols)
		if e != nil {
			respond(w, nil, e)
			return
		}
		if r.Context().Err() != nil {
			return
		}
		v, e := service.Pull(r.Context(), symbols)
		respond(w, v, e)
	})
	m.HandleFunc("POST /v3/permissions/probe", func(w http.ResponseWriter, r *http.Request) { servePermissionProbe(service, w, r) })
	m.HandleFunc("GET /v3/quote-budget", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" {
			respond(w, nil, ErrInvalid)
			return
		}
		write(w, 200, service.Budget())
	})
	m.HandleFunc("GET /v3/kline", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		n, e := strconv.Atoi(q.Get("count"))
		if e != nil {
			respond(w, nil, ErrInvalid)
			return
		}
		v, e := h.History(r.Context(), Query{q.Get("symbol"), q.Get("period"), q.Get("adjust"), q.Get("session"), n})
		respond(w, v, e)
	})
	m.HandleFunc("GET /v3/events", func(w http.ResponseWriter, r *http.Request) {
		_, ok := w.(http.Flusher)
		if !ok {
			respond(w, nil, ErrUnsupported)
			return
		}
		if len(r.URL.RawQuery) > 1024 {
			respond(w, nil, ErrInvalid)
			return
		}
		q, e := url.ParseQuery(r.URL.RawQuery)
		if e != nil || len(q) != 1 || r.Header.Get("Last-Event-ID") != "" {
			respond(w, nil, ErrInvalid)
			return
		}
		var symbols []string
		if len(q["symbol"]) == 1 {
			s, e := Normalize(q.Get("symbol"))
			if e != nil {
				respond(w, nil, e)
				return
			}
			symbols = []string{s}
		} else {
			symbols, e = quoteRequest(r, min(g.policy.MaxSymbols, MaxStreamSymbols))
			if e != nil {
				respond(w, nil, e)
				return
			}
		}
		if r.Context().Err() != nil {
			return
		}
		e = service.Stream(r.Context(), symbols, func(ctx context.Context, ch <-chan Event) error {
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("Cache-Control", "no-store")
			_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(5 * time.Second))
			w.WriteHeader(200)
			if !flushEvent(w) {
				return nil
			}
			tick := time.NewTicker(15 * time.Second)
			defer tick.Stop()
			for {
				select {
				case <-ctx.Done():
					return nil
				case <-tick.C:
					_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(5 * time.Second))
					if _, e := fmt.Fprint(w, ": heartbeat\n\n"); e != nil {
						return nil
					}
					if !flushEvent(w) {
						return nil
					}
				case ev, ok := <-ch:
					_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(5 * time.Second))
					if !ok {
						return nil
					}
					b, e := json.Marshal(ev)
					if e != nil {
						return nil
					}
					if _, e = fmt.Fprintf(w, "id: %d\ndata: %s\n\n", ev.Sequence, b); e != nil {
						return nil
					}
					if !flushEvent(w) {
						return nil
					}
				}
			}
		})
		if e != nil {
			respond(w, nil, e)
		}
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/health" && (token == "" || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1) {
			write(w, 401, map[string]string{"error": "unauthorized"})
			return
		}
		m.ServeHTTP(w, r)
	})
}
func write(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func respond(w http.ResponseWriter, v any, e error) {
	if e == nil {
		write(w, 200, v)
		return
	}
	status := 502
	msg := "upstream_error"
	switch {
	case errors.Is(e, ErrInvalid):
		status = 400
		msg = "invalid_request"
	case errors.Is(e, ErrCapacity):
		status = 429
		msg = "capacity_exceeded"
	case errors.Is(e, ErrUnsupported):
		status = 501
		msg = "unsupported"
	case errors.Is(e, ErrClosed):
		status = 503
		msg = "unavailable"
	}
	write(w, status, map[string]string{"error": msg})
}

// A write deadline applies to one write/flush, not to the idle time until
// the next heartbeat. Clear it immediately after a successful flush.
func flushEvent(w http.ResponseWriter) bool {
	rc := http.NewResponseController(w)
	if e := rc.Flush(); e != nil {
		return false
	}
	_ = rc.SetWriteDeadline(time.Time{})
	return true
}
