package hub

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"
)

type quoteCountProvider struct {
	fake
	pulls int
}

func (f *quoteCountProvider) Quotes(context.Context, []string) ([]Quote, error) {
	f.pulls++
	return []Quote{}, nil
}

func TestQuoteGateHTTPBudget(t *testing.T) {
	p := DefaultQuotePolicy()
	p.PullsPerWindow = 2
	now := time.Now()
	g := newQuoteGate(p, func() time.Time { return now })
	f := &quoteCountProvider{}
	h := New(f, 2, 2)
	defer h.Close()
	handler := guardedHandler(h, "token", g)
	call := func(path, token string) int {
		r := httptest.NewRequest("GET", path, nil)
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		return w.Code
	}
	for _, tc := range []struct {
		path, token string
		code        int
	}{
		{"/v3/quote?symbols=AAPL.US", "wrong", 401},
		{"/v3/quote?symbols=AAPL.US,US:AAPL", "token", 400},
		{"/v3/quote?symbols=AAPL.US&symbols=MSFT.US", "token", 400},
		{"/v3/quote?symbols=AAPL.US", "token", 200},
		{"/v3/quote?symbols=MSFT.US", "token", 200},
		{"/v3/quote?symbols=700.HK", "token", 429},
		{"/v3/quote-budget", "token", 200},
	} {
		if code := call(tc.path, tc.token); code != tc.code {
			t.Fatal(tc, code)
		}
	}
	if f.pulls != 2 {
		t.Fatal(f.pulls)
	}
	now = now.Add(p.Window)
	if call("/v3/quote?symbols=700.HK", "token") != 200 || f.pulls != 3 {
		t.Fatal("window not released")
	}
}

func TestStreamGateAndCleanupBudget(t *testing.T) {
	p := DefaultQuotePolicy()
	p.StreamStartsPerWindow = 2
	p.ConcurrentStreams = 1
	now := time.Now()
	g := newQuoteGate(p, func() time.Time { return now })
	if !g.take(true) || g.take(true) {
		t.Fatal("concurrency gate")
	}
	g.release(true)
	if !g.take(true) {
		t.Fatal("slot not released")
	}
	g.release(true)
	if g.take(true) {
		t.Fatal("churn bypass")
	}
	now = now.Add(p.Window)
	if !g.take(true) {
		t.Fatal("window not released")
	}
	g.release(true)
	if g.view()["active_streams"] != 0 {
		t.Fatal("leaked slot")
	}
}

func TestEventLifetimeReleasesUpstream(t *testing.T) {
	p := DefaultQuotePolicy()
	p.StreamLifetime = time.Second
	f := &fake{}
	h := New(f, 2, 2)
	defer h.Close()
	g := newQuoteGate(p, time.Now)
	r := httptest.NewRequest("GET", "/v3/events?symbol=AAPL.US", nil)
	r.Header.Set("Authorization", "Bearer token")
	w := httptest.NewRecorder()
	guardedHandler(h, "token", g).ServeHTTP(w, r)
	if w.Code != 200 || f.sub != 1 || f.unsub != 1 || g.view()["active_streams"] != 0 || h.Status()["clients"] != 0 {
		t.Fatal(w.Code, f, g.view(), h.Status())
	}
}
