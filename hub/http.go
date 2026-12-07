package hub

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

func Handler(h *Hub, token string) http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) { write(w, 200, map[string]string{"status": "running"}) })
	m.HandleFunc("GET /v3/status", func(w http.ResponseWriter, r *http.Request) { write(w, 200, h.Status()) })
	m.HandleFunc("GET /v3/quote", func(w http.ResponseWriter, r *http.Request) {
		v, e := h.Quotes(r.Context(), strings.Split(r.URL.Query().Get("symbols"), ","))
		respond(w, v, e)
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
		f, ok := w.(http.Flusher)
		if !ok {
			respond(w, nil, ErrUnsupported)
			return
		}
		ch, stop, e := h.Subscribe(r.Context(), r.URL.Query().Get("symbol"))
		if e != nil {
			respond(w, nil, e)
			return
		}
		defer stop()
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(200)
		f.Flush()
		tick := time.NewTicker(15 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case <-tick.C:
				if _, e := fmt.Fprint(w, ": heartbeat\n\n"); e != nil {
					return
				}
				f.Flush()
			case ev, ok := <-ch:
				if !ok {
					return
				}
				b, e := json.Marshal(ev)
				if e != nil {
					return
				}
				if _, e = fmt.Fprintf(w, "id: %d\ndata: %s\n\n", ev.Sequence, b); e != nil {
					return
				}
				f.Flush()
			}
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
