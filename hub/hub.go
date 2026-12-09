package hub

import (
	"context"
	"errors"
	"math/rand/v2"
	"sort"
	"sync"
	"time"
)

type listener struct {
	symbols map[string]bool
	ch      chan Event
}
type Hub struct {
	p            Provider
	limit, queue int
	ops          sync.Mutex // serialize upstream changes and shutdown; never held by Publish
	mu           sync.Mutex
	clients      map[uint64]listener
	refs         map[string]int
	upstream     map[string]bool
	latest       map[string]Quote
	next, seq    uint64
	epoch        uint64 // incremented after each successful reconcile
	closed       bool
	uncertain    bool
}

func New(p Provider, limit, queue int) *Hub {
	if limit < 1 || limit > 500 {
		limit = 480
	}
	if queue < 1 {
		queue = 64
	}
	return &Hub{p: p, limit: limit, queue: queue, clients: map[uint64]listener{}, refs: map[string]int{}, upstream: map[string]bool{}, latest: map[string]Quote{}}
}
func (h *Hub) Quotes(ctx context.Context, symbols []string) ([]Quote, error) {
	if len(symbols) == 0 || len(symbols) > 500 {
		return nil, ErrInvalid
	}
	ss := make([]string, 0, len(symbols))
	seen := map[string]bool{}
	for _, s := range symbols {
		n, e := Normalize(s)
		if e != nil {
			return nil, e
		}
		if !seen[n] {
			ss = append(ss, n)
			seen[n] = true
		}
	}
	h.mu.Lock()
	closed := h.closed
	h.mu.Unlock()
	if closed {
		return nil, ErrClosed
	}
	return h.p.Quotes(ctx, ss)
}
func (h *Hub) History(ctx context.Context, q Query) (Series, error) {
	q, e := Validate(q)
	if e != nil {
		return Series{}, e
	}
	h.mu.Lock()
	closed := h.closed
	h.mu.Unlock()
	if closed {
		return Series{}, ErrClosed
	}
	return h.p.History(ctx, q)
}

const MaxStreamSymbols = 4

func (h *Hub) Subscribe(ctx context.Context, s string) (<-chan Event, func(), error) {
	return h.SubscribeMany(ctx, []string{s})
}

// One listener and ordered queue, with an independent reference per symbol.
// Check capacity for the entire set before making any upstream call.
func (h *Hub) SubscribeMany(ctx context.Context, symbols []string) (<-chan Event, func(), error) {
	if len(symbols) < 1 || len(symbols) > MaxStreamSymbols {
		return nil, nil, ErrInvalid
	}
	ss := make([]string, 0, len(symbols))
	set := map[string]bool{}
	for _, s := range symbols {
		n, e := Normalize(s)
		if e != nil || set[n] {
			return nil, nil, ErrInvalid
		}
		ss = append(ss, n)
		set[n] = true
	}
	h.ops.Lock()
	defer h.ops.Unlock()
	if e := ctx.Err(); e != nil {
		return nil, nil, e
	}
	h.mu.Lock()
	if h.closed || h.uncertain {
		h.mu.Unlock()
		return nil, nil, ErrClosed
	}
	var first []string
	cached := 0
	for _, s := range ss {
		if !h.upstream[s] {
			first = append(first, s)
		}
		if _, ok := h.latest[s]; ok {
			cached++
		}
	}
	if len(h.upstream)+len(first) > h.limit || cached > h.queue {
		h.mu.Unlock()
		return nil, nil, ErrCapacity
	}
	h.next++
	id := h.next
	ch := make(chan Event, h.queue)
	h.clients[id] = listener{set, ch}
	for _, s := range ss {
		h.refs[s]++
		if q, ok := h.latest[s]; ok {
			h.seq++
			ch <- Event{"quote", h.seq, q}
		}
	}
	h.mu.Unlock()
	fail := func(e error) (<-chan Event, func(), error) {
		h.mu.Lock()
		h.removeLocked(id)
		// Attempted upstream operations may have succeeded. Reconcile
		// retains existing clients and drops only unreferenced symbols.
		h.uncertain = true
		h.mu.Unlock()
		return nil, nil, e
	}
	for _, s := range first {
		if e := ctx.Err(); e != nil {
			return fail(e)
		}
		h.mu.Lock()
		_, alive := h.clients[id]
		if alive {
			h.upstream[s] = true
		}
		h.mu.Unlock()
		if !alive {
			return fail(ErrCapacity)
		}
		if e := h.p.Subscribe(ctx, s); e != nil {
			return fail(e)
		}
	}
	h.mu.Lock()
	_, alive := h.clients[id]
	h.mu.Unlock()
	if !alive {
		return fail(ErrCapacity)
	}
	if e := ctx.Err(); e != nil {
		return fail(e)
	}
	var once sync.Once
	stop := func() { once.Do(func() { h.unsubscribe(id, ss) }) }
	return ch, stop, nil
}
func (h *Hub) removeLocked(id uint64) {
	if l, ok := h.clients[id]; ok {
		delete(h.clients, id)
		for s := range l.symbols {
			h.refs[s]--
			if h.refs[s] == 0 {
				delete(h.refs, s)
			}
		}
		close(l.ch)
	}
}
func (h *Hub) unsubscribe(id uint64, ss []string) {
	h.ops.Lock()
	defer h.ops.Unlock()
	h.mu.Lock()
	h.removeLocked(id)
	var drop []string
	for _, s := range ss {
		if !h.closed && h.refs[s] == 0 && h.upstream[s] {
			drop = append(drop, s)
		}
	}
	h.mu.Unlock()
	sort.Strings(drop)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, s := range drop {
		if e := ctx.Err(); e != nil {
			h.mu.Lock()
			h.uncertain = true
			h.mu.Unlock()
			return
		}
		e := h.p.Unsubscribe(ctx, s)
		h.mu.Lock()
		if e == nil {
			delete(h.upstream, s)
			delete(h.latest, s)
		} else {
			h.uncertain = true
		}
		h.mu.Unlock()
	}
}

// Publish is safe from the provider callback; bounded queues close slow clients
// instead of silently dropping events. Client must reconnect and pull snapshot.
func (h *Hub) Publish(q Quote) {
	s, e := Normalize(q.Symbol)
	if e != nil || q.EventAt <= 0 || q.Last == "" {
		return
	}
	q.Symbol = s
	q.ReceivedAt = time.Now().UnixMilli()
	h.mu.Lock()
	if h.closed || !h.upstream[s] {
		h.mu.Unlock()
		return
	}
	if old, ok := h.latest[s]; ok && q.EventAt < old.EventAt {
		h.mu.Unlock()
		return
	}
	h.latest[s] = q
	h.seq++
	ev := Event{"quote", h.seq, q}
	slow := map[string]bool{}
	for id, l := range h.clients {
		if l.symbols[s] {
			select {
			case l.ch <- ev:
			default:
				for sym := range l.symbols {
					slow[sym] = true
				}
				h.removeLocked(id)
				// Discard buffered data on overflow, rather than drain a revoked queue.
				for range l.ch {
				}
			}
		}
	}
	h.mu.Unlock()
	if len(slow) > 0 {
		ss := make([]string, 0, len(slow))
		for sym := range slow {
			ss = append(ss, sym)
		}
		go h.unsubscribe(0, ss)
	}
}
func (h *Hub) Status() map[string]any {
	h.mu.Lock()
	defer h.mu.Unlock()
	status := "ok"
	if h.closed {
		status = "closed"
	} else if h.uncertain {
		status = "reconcile_required"
	}
	return map[string]any{"status": status, "clients": len(h.clients), "desired_symbols": len(h.refs), "upstream_symbols": len(h.upstream), "limit": h.limit, "epoch": h.epoch}
}
func (h *Hub) Close() error {
	h.ops.Lock()
	defer h.ops.Unlock()
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil
	}
	h.closed = true
	for id := range h.clients {
		h.removeLocked(id)
	}
	h.mu.Unlock()
	return h.p.Close()
}

// Reconcile converges the upstream subscription set to the desired set after an
// ambiguous provider failure. Provider.Subscribe must be idempotent for symbols
// that are already subscribed. On any error the hub stays reconcile_required and
// the call can be repeated. Success starts a new epoch.
func (h *Hub) Reconcile(ctx context.Context) error {
	h.ops.Lock()
	defer h.ops.Unlock()
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return ErrClosed
	}
	if !h.uncertain {
		h.mu.Unlock()
		return nil
	}
	var want, drop []string
	for s := range h.refs {
		want = append(want, s)
	}
	for s := range h.upstream {
		if h.refs[s] == 0 {
			drop = append(drop, s)
		}
	}
	h.mu.Unlock()
	sort.Strings(want)
	sort.Strings(drop)
	for _, s := range want {
		if e := h.p.Subscribe(ctx, s); e != nil {
			return e
		}
		h.mu.Lock()
		h.upstream[s] = true
		h.mu.Unlock()
	}
	for _, s := range drop {
		if e := h.p.Unsubscribe(ctx, s); e != nil {
			return e
		}
		h.mu.Lock()
		delete(h.upstream, s)
		delete(h.latest, s)
		h.mu.Unlock()
	}
	h.mu.Lock()
	h.uncertain = false
	h.epoch++
	h.mu.Unlock()
	return nil
}

// Supervise retries Reconcile with exponential backoff and jitter until ctx ends
// or the hub closes. It does nothing while the hub is healthy.
func (h *Hub) Supervise(ctx context.Context, min, max time.Duration) {
	delay := min
	for {
		t := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
		switch e := h.Reconcile(ctx); {
		case e == nil:
			delay = min
		case errors.Is(e, ErrClosed):
			return
		default:
			delay = min2(delay*2, max)
			delay += time.Duration(rand.Int64N(int64(delay)/4 + 1))
		}
	}
}

func min2(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}
