package hub

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"testing"
	"time"
)

type contractQuoteProvider struct {
	fake
	h *Hub
}

func (p *contractQuoteProvider) Quotes(_ context.Context, symbols []string) ([]Quote, error) {
	return []Quote{{Symbol: symbols[0], Last: "123.45", PrevClose: "120", EventAt: time.Now().Add(-time.Second).UnixMilli(), ReceivedAt: time.Now().UnixMilli(), Session: "unknown", Quality: "unknown", Source: "longbridge"}}, nil
}
func (p *contractQuoteProvider) Subscribe(_ context.Context, s string) error {
	p.sub++
	p.h.Publish(Quote{Symbol: s, Last: "124.50", EventAt: time.Now().Add(-time.Second).UnixMilli(), Session: "regular", Quality: "unknown", Source: "longbridge", SourceSequence: 42})
	return nil
}

// Export actual Handler bytes, not a separately reconstructed wire schema.
// Synthetic provider only, including the normal SSE expiry/unsubscribe path.
func TestOpenBarQuoteWireContract(t *testing.T) {
	p := &contractQuoteProvider{}
	h := New(p, 2, 2)
	p.h = h
	defer h.Close()
	policy := DefaultQuotePolicy()
	policy.StreamLifetime = time.Second
	handler, e := HandlerWithQuotePolicy(h, "synthetic-token-123", policy)
	if e != nil {
		t.Fatal(e)
	}
	call := func(path string) *httptest.ResponseRecorder {
		r := httptest.NewRequest("GET", path, nil)
		r.Header.Set("Authorization", "Bearer synthetic-token-123")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != 200 {
			t.Fatal(path, w.Code)
		}
		return w
	}
	q := call("/v3/quote?symbols=AAPL.US")
	s := call("/v3/events?symbol=AAPL.US")
	budget := call("/v3/quote-budget")
	if p.sub != 1 || p.unsub != 1 || h.Status()["clients"] != 0 {
		t.Fatal("subscription leak")
	}
	out := struct {
		Quote  string `json:"quote"`
		SSE    string `json:"sse"`
		Budget string `json:"budget"`
	}{q.Body.String(), s.Body.String(), budget.Body.String()}
	raw, e := json.Marshal(out)
	if e != nil {
		t.Fatal(e)
	}
	if path := os.Getenv("HUB_SYNTHETIC_QUOTE_OUT"); path != "" {
		if e = os.WriteFile(path, raw, 0600); e != nil {
			t.Fatal(e)
		}
	}
}
