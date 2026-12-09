package hub

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"reflect"
	"testing"
	"time"
)

func TestMultiQuoteSharedReferencesAndCapacity(t *testing.T) {
	p := &fake{}
	h := New(p, 3, 8)
	defer h.Close()
	ctx := context.Background()
	a, sa, e := h.SubscribeMany(ctx, []string{"AAPL.US", "MSFT.US"})
	if e != nil {
		t.Fatal(e)
	}
	b, sb, e := h.SubscribeMany(ctx, []string{"MSFT.US", "700.HK"})
	if e != nil {
		t.Fatal(e)
	}
	if p.sub != 3 {
		t.Fatal(p.sub)
	}
	if _, _, e = h.SubscribeMany(ctx, []string{"AAPL.US", "NVDA.US"}); !errors.Is(e, ErrCapacity) || p.sub != 3 {
		t.Fatal(e, p.sub)
	}
	h.Publish(Quote{Symbol: "AAPL.US", Last: "100", EventAt: 10})
	h.Publish(Quote{Symbol: "MSFT.US", Last: "200", EventAt: 10})
	h.Publish(Quote{Symbol: "700.HK", Last: "300", EventAt: 10})
	x, y := <-a, <-a
	if x.Quote.Symbol != "AAPL.US" || y.Quote.Symbol != "MSFT.US" || x.Sequence >= y.Sequence {
		t.Fatal(x, y)
	}
	x, y = <-b, <-b
	if x.Quote.Symbol != "MSFT.US" || y.Quote.Symbol != "700.HK" || x.Sequence >= y.Sequence {
		t.Fatal(x, y)
	}
	sa()
	sa()
	if p.unsub != 1 || h.Status()["desired_symbols"] != 2 {
		t.Fatal(p.unsub, h.Status())
	}
	sb()
	if p.unsub != 3 || h.Status()["clients"] != 0 || h.Status()["upstream_symbols"] != 0 {
		t.Fatal(p.unsub, h.Status())
	}
}

type partialMultiProvider struct {
	*setFake
	failSymbol string
}

func (p *partialMultiProvider) Subscribe(ctx context.Context, s string) error {
	if e := p.setFake.Subscribe(ctx, s); e != nil {
		return e
	}
	if s == p.failSymbol {
		return errors.New("ambiguous")
	}
	return nil
}
func TestMultiQuotePartialStartupReconcile(t *testing.T) {
	p := &partialMultiProvider{newSetFake(), "MSFT.US"}
	h := New(p, 4, 8)
	defer h.Close()
	ctx := context.Background()
	_, stop, e := h.Subscribe(ctx, "700.HK")
	if e != nil {
		t.Fatal(e)
	}
	defer stop()
	ch, stopFailed, e := h.SubscribeMany(ctx, []string{"700.HK", "AAPL.US", "MSFT.US", "NVDA.US"})
	if e == nil || ch != nil || stopFailed != nil || h.Status()["clients"] != 1 || h.Status()["status"] != "reconcile_required" {
		t.Fatal(e, h.Status())
	}
	if !reflect.DeepEqual(p.set(), []string{"700.HK", "AAPL.US", "MSFT.US"}) {
		t.Fatal(p.set())
	}
	if e = h.Reconcile(ctx); e != nil || !reflect.DeepEqual(p.set(), []string{"700.HK"}) {
		t.Fatal(e, p.set())
	}
}
func TestMultiQuoteOverflowRevokesWholeListener(t *testing.T) {
	p := newSetFake()
	h := New(p, 4, 1)
	defer h.Close()
	ch, stop, e := h.SubscribeMany(context.Background(), []string{"AAPL.US", "MSFT.US"})
	if e != nil {
		t.Fatal(e)
	}
	defer stop()
	h.Publish(Quote{Symbol: "AAPL.US", Last: "100", EventAt: 10})
	h.Publish(Quote{Symbol: "MSFT.US", Last: "200", EventAt: 10})
	if _, ok := <-ch; ok {
		t.Fatal("revoked queue retained data")
	}
	stop()
	if len(p.set()) != 0 || h.Status()["clients"] != 0 {
		t.Fatal(p.set(), h.Status())
	}
}
func TestOpenBarMultiQuoteWireContract(t *testing.T) {
	p := &contractQuoteProvider{}
	h := New(p, 4, 8)
	p.h = h
	defer h.Close()
	policy := DefaultQuotePolicy()
	policy.StreamLifetime = time.Second
	policy.StreamStartsPerWindow = 3
	g := newQuoteGate(policy, time.Now)
	handler := guardedHandler(h, "synthetic-token-123", g)
	call := func(path string, status int) *httptest.ResponseRecorder {
		r := httptest.NewRequest("GET", path, nil)
		r.Header.Set("Authorization", "Bearer synthetic-token-123")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatal(path, w.Code, status)
		}
		return w
	}
	for _, path := range []string{"/v3/events?symbols=AAPL.US,US:AAPL", "/v3/events?symbols=AAPL.US,MSFT.US,NVDA.US,700.HK,TSLA.US", "/v3/events?symbols=AAPL.US&symbol=MSFT.US"} {
		call(path, 400)
	}
	s := call("/v3/events?symbols=AAPL.US,MSFT.US", 200)
	call("/v3/events?symbols=AAPL.US,MSFT.US", 429)
	if p.sub != 2 || p.unsub != 2 || h.Status()["clients"] != 0 || g.view()["stream_starts_used"] != 2 || g.view()["active_streams"] != 0 {
		t.Fatal(p.sub, p.unsub, g.view())
	}
	out := struct {
		SSE string `json:"sse"`
	}{s.Body.String()}
	if path := os.Getenv("HUB_SYNTHETIC_MULTI_QUOTE_OUT"); path != "" {
		raw, e := json.Marshal(out)
		if e != nil {
			t.Fatal(e)
		}
		if e = os.WriteFile(path, raw, 0600); e != nil {
			t.Fatal(e)
		}
	}
}
