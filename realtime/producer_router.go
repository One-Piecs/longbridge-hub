package realtime

import (
	"crypto/subtle"
	"net/http"
	"net/url"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

// ProducerRouter is an offline, fixed-path read adapter. Each admitted
// request captures exactly one epoch's handlers; it never follows a
// replacement. No HTTP request can start, ACK, seed or subscribe.
type ProducerRouter struct {
	producer         *TradeProducer
	token            string
	clock            func() time.Time
	epoch            *TradeEpoch // protected by producer.mu
	snapshot, events http.Handler
	streamSlot       chan struct{}
	readSlot         chan struct{}
}

// Must be constructed once, before any producer attempt. It is mutually
// exclusive with the direct per-attempt Handler factory.
func (p *TradeProducer) NewRouter(token string, clock func() time.Time) (*ProducerRouter, error) {
	if len(token) < 16 || clock == nil {
		return nil, hub.ErrInvalid
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, hub.ErrClosed
	}
	if p.routeIssued || p.attempts != 0 {
		return nil, ErrStreamExists
	}
	p.routeIssued = true
	return &ProducerRouter{producer: p, token: token, clock: clock, streamSlot: make(chan struct{}, 1), readSlot: make(chan struct{}, 2)}, nil
}
func (r *ProducerRouter) selectHandler(stream bool) (http.Handler, error) {
	p := r.producer
	p.mu.Lock()
	defer p.mu.Unlock()
	e, err := p.admitted(p.current)
	if err != nil {
		r.epoch, r.snapshot, r.events = nil, nil, nil
		return nil, err
	}
	select {
	case <-e.revoked:
		r.epoch, r.snapshot, r.events = nil, nil, nil
		return nil, ErrEpoch
	default:
	}
	if r.epoch != e {
		h, s, err := p.owner.Handlers(e, r.token, r.clock)
		if err != nil {
			return nil, err
		}
		r.epoch, r.snapshot, r.events = e, h, s
	}
	if stream {
		return r.events, nil
	}
	return r.snapshot, nil
}
func (r *ProducerRouter) ServeHTTP(w http.ResponseWriter, q *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if subtle.ConstantTimeCompare([]byte(q.Header.Get("Authorization")), []byte("Bearer "+r.token)) != 1 {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	stream := q.URL.Path == "/v3/provisional-minute/events"
	if !stream && q.URL.Path != "/v3/provisional-minute" {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if q.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if len(q.URL.RawQuery) > 1024 || q.Header.Get("Last-Event-ID") != "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	args, err := url.ParseQuery(q.URL.RawQuery)
	if err != nil || len(args) != 1 || len(args["symbol"]) != 1 || args.Get("symbol") != r.producer.d.Symbol {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if q.Context().Err() != nil {
		return
	}
	slot := r.readSlot
	if stream {
		slot = r.streamSlot
	}
	select {
	case slot <- struct{}{}:
		defer func() { <-slot }()
	default:
		w.WriteHeader(http.StatusTooManyRequests)
		return
	}
	h, err := r.selectHandler(stream)
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	// No producer lock across network IO. The captured handler is safe
	// even if End and the next ACK run before the first frame is written.
	h.ServeHTTP(w, q)
}
