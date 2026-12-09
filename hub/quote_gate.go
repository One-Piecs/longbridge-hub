package hub

import (
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// QuotePolicy bounds client-originated provider work for one live Hub session.
// These are local safety limits, not provider entitlements. Internal
// reconciliation remains independent so cleanup is never denied by a budget.
type QuotePolicy struct {
	MaxSymbols, PullsPerWindow, ConcurrentPulls int
	StreamStartsPerWindow, ConcurrentStreams    int
	Window, StreamLifetime                      time.Duration
}

func DefaultQuotePolicy() QuotePolicy {
	return QuotePolicy{MaxSymbols: 32, PullsPerWindow: 6, ConcurrentPulls: 1,
		StreamStartsPerWindow: 8, ConcurrentStreams: 8, Window: time.Minute, StreamLifetime: 5 * time.Minute}
}

// Validate checks local policy bounds without starting any provider work.
func (p QuotePolicy) Validate() error {
	if !p.valid() {
		return ErrInvalid
	}
	return nil
}
func (p QuotePolicy) valid() bool {
	return p.MaxSymbols >= 1 && p.MaxSymbols <= 500 && p.PullsPerWindow >= 0 && p.PullsPerWindow <= 1000 &&
		p.ConcurrentPulls >= 1 && p.ConcurrentPulls <= 32 && p.StreamStartsPerWindow >= 0 && p.StreamStartsPerWindow <= 1000 &&
		p.ConcurrentStreams >= 1 && p.ConcurrentStreams <= 480 && p.Window >= time.Second && p.Window <= time.Hour &&
		p.StreamLifetime >= time.Second && p.StreamLifetime <= time.Hour
}

type quoteGate struct {
	mu                         sync.Mutex
	policy                     QuotePolicy
	now                        func() time.Time
	pulls, starts              []time.Time
	activePulls, activeStreams int
}

func newQuoteGate(p QuotePolicy, now func() time.Time) *quoteGate {
	return &quoteGate{policy: p, now: now}
}
func pruneQuoteTimes(v []time.Time, now time.Time, w time.Duration) []time.Time {
	n := 0
	for n < len(v) && now.Sub(v[n]) >= w {
		n++
	}
	return v[n:]
}
func (g *quoteGate) take(stream bool) bool { return g.takeUnits(stream, 1) }
func (g *quoteGate) takeUnits(stream bool, units int) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	times, active, limit, concurrent := &g.pulls, &g.activePulls, g.policy.PullsPerWindow, g.policy.ConcurrentPulls
	if stream {
		times, active, limit, concurrent = &g.starts, &g.activeStreams, g.policy.StreamStartsPerWindow, g.policy.ConcurrentStreams
	}
	now := g.now()
	*times = pruneQuoteTimes(*times, now, g.policy.Window)
	if units < 1 || units > limit-len(*times) || *active >= concurrent {
		return false
	}
	for i := 0; i < units; i++ {
		*times = append(*times, now)
	}
	*active++
	return true
}
func (g *quoteGate) release(stream bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if stream {
		g.activeStreams--
	} else {
		g.activePulls--
	}
}
func (g *quoteGate) view() map[string]any {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.now()
	g.pulls = pruneQuoteTimes(g.pulls, now, g.policy.Window)
	g.starts = pruneQuoteTimes(g.starts, now, g.policy.Window)
	return map[string]any{"mode": "local_process_quote_budget", "window_ms": g.policy.Window.Milliseconds(),
		"max_symbols_per_pull": g.policy.MaxSymbols, "pull_limit": g.policy.PullsPerWindow,
		"pulls_used": len(g.pulls), "active_pulls": g.activePulls, "concurrent_pull_limit": g.policy.ConcurrentPulls,
		"stream_start_limit": g.policy.StreamStartsPerWindow, "max_symbols_per_stream": min(g.policy.MaxSymbols, MaxStreamSymbols), "stream_starts_used": len(g.starts),
		"active_streams": g.activeStreams, "concurrent_stream_limit": g.policy.ConcurrentStreams,
		"stream_lifetime_ms": g.policy.StreamLifetime.Milliseconds()}
}
func quoteRequest(r *http.Request, max int) ([]string, error) {
	if len(r.URL.RawQuery) > 16384 {
		return nil, ErrInvalid
	}
	q, e := url.ParseQuery(r.URL.RawQuery)
	if e != nil || len(q) != 1 || len(q["symbols"]) != 1 {
		return nil, ErrInvalid
	}
	ss := strings.Split(q.Get("symbols"), ",")
	return normalizeQuoteSymbols(ss, max)
}
