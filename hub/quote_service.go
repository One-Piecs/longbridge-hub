package hub

import (
	"context"
	"sync"
	"time"
)

// QuoteService is the transport-neutral admission boundary for quotes,
// permission probes and subscriptions. One instance per Engine session;
// all adapters must share it. The low-level Hub is not a client API.
type QuoteService struct {
	hub     *Hub
	gate    *quoteGate
	candles *quoteGate
	pages   *quoteGate
	life    context.Context
	cancel  context.CancelFunc
	mu      sync.Mutex
	closed  bool
	active  sync.WaitGroup

	displayFlights desktopHistoryFlights
}

func NewQuoteService(h *Hub, p QuotePolicy) (*QuoteService, error) {
	return NewQuoteServiceContext(context.Background(), h, p)
}
func NewQuoteServiceContext(ctx context.Context, h *Hub, p QuotePolicy) (*QuoteService, error) {
	if ctx == nil || h == nil || !p.valid() {
		return nil, ErrInvalid
	}
	return newQuoteServiceWithGate(ctx, h, newQuoteGate(p, time.Now)), nil
}
func newQuoteServiceWithGate(ctx context.Context, h *Hub, g *quoteGate) *QuoteService {
	life, cancel := context.WithCancel(ctx)
	// Independent bounded interactive display lanes: recent candles are
	// ordinary quote RPCs, offset history has a separate smaller budget.
	recent, pages := DefaultQuotePolicy(), DefaultQuotePolicy()
	recent.PullsPerWindow, recent.ConcurrentPulls = 24, 2
	pages.PullsPerWindow, pages.ConcurrentPulls = 6, 1
	return &QuoteService{hub: h, gate: g, candles: newQuoteGate(recent, g.now), pages: newQuoteGate(pages, g.now), life: life, cancel: cancel}
}

// admit binds each admitted call to both the caller and Engine lifetime.
// Close admission under the same mutex before waiting, so no Add races
// with Wait. Never hold this lock while calling the upstream provider.
func (s *QuoteService) admit(parent context.Context) (context.Context, func(), error) {
	if parent == nil {
		return nil, nil, ErrInvalid
	}
	if e := parent.Err(); e != nil {
		return nil, nil, e
	}
	s.mu.Lock()
	if s.closed || s.life.Err() != nil {
		s.mu.Unlock()
		return nil, nil, ErrClosed
	}
	s.active.Add(1)
	s.mu.Unlock()
	call, cancel := context.WithCancel(parent)
	stop := context.AfterFunc(s.life, cancel)
	return call, func() { stop(); cancel(); s.active.Done() }, nil
}

// Drain rejects new work, cancels existing calls and waits for actual
// return (including stream unsubscribe). A blocked caller keeps Drain
// blocked; the Engine must not release its provider or owner prematurely.
func (s *QuoteService) Drain() {
	s.mu.Lock()
	s.closed = true
	s.cancel()
	s.mu.Unlock()
	s.active.Wait()
}
func (s *QuoteService) Budget() map[string]any { return s.gate.view() }

func normalizeQuoteSymbols(ss []string, max int) ([]string, error) {
	if len(ss) < 1 || len(ss) > max {
		return nil, ErrInvalid
	}
	out := make([]string, 0, len(ss))
	seen := map[string]bool{}
	for _, symbol := range ss {
		n, e := Normalize(symbol)
		if e != nil || seen[n] {
			return nil, ErrInvalid
		}
		seen[n] = true
		out = append(out, n)
	}
	return out, nil
}
func (s *QuoteService) Pull(ctx context.Context, symbols []string) ([]Quote, error) {
	ss, e := normalizeQuoteSymbols(symbols, s.gate.policy.MaxSymbols)
	if e != nil {
		return nil, e
	}
	admitted, finish, e := s.admit(ctx)
	if e != nil {
		return nil, e
	}
	defer finish()
	if !s.gate.take(false) {
		return nil, ErrCapacity
	}
	defer s.gate.release(false)
	call, cancel := context.WithTimeout(admitted, 5*time.Second)
	defer cancel()
	return s.hub.Quotes(call, ss)
}

// Stream owns admission and subscription cleanup until consume returns.
// The callback must honor its context and must not retain the event channel.
// The same bounded lifetime and per-symbol churn accounting apply to all
// consumers. The caller must join calls before closing the underlying Hub.
func (s *QuoteService) Stream(ctx context.Context, symbols []string, consume func(context.Context, <-chan Event) error) error {
	ss, e := normalizeQuoteSymbols(symbols, min(s.gate.policy.MaxSymbols, MaxStreamSymbols))
	if e != nil || consume == nil {
		return ErrInvalid
	}
	admitted, finish, e := s.admit(ctx)
	if e != nil {
		return e
	}
	defer finish()
	if !s.gate.takeUnits(true, len(ss)) {
		return ErrCapacity
	}
	defer s.gate.release(true)
	call, cancel := context.WithTimeout(admitted, s.gate.policy.StreamLifetime)
	defer cancel()
	ch, stop, e := s.hub.SubscribeMany(call, ss)
	if e != nil {
		return e
	}
	defer stop()
	return consume(call, ch)
}
