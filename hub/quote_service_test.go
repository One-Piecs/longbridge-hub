package hub

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"
	"time"
)

func TestQuoteServiceSharedHTTPAndDirectBudget(t *testing.T) {
	p := DefaultQuotePolicy()
	p.PullsPerWindow = 2
	provider := &quoteCountProvider{}
	h := New(provider, 4, 4)
	defer h.Close()
	svc, e := NewQuoteService(h, p)
	if e != nil {
		t.Fatal(e)
	}
	handler := HandlerWithQuoteService(svc, "fixture-token")
	call := func(path string) int {
		req := httptest.NewRequest("GET", path, nil)
		req.Header.Set("Authorization", "Bearer fixture-token")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		return w.Code
	}
	ctx := context.Background()
	if _, e = svc.Pull(ctx, []string{"AAPL.US", "US:AAPL"}); !errors.Is(e, ErrInvalid) {
		t.Fatal(e)
	}
	if _, e = svc.Pull(ctx, []string{"AAPL.US"}); e != nil {
		t.Fatal(e)
	}
	if call("/v3/quote?symbols=MSFT.US") != 200 {
		t.Fatal("HTTP pull failed")
	}
	if _, e = svc.Pull(ctx, []string{"700.HK"}); !errors.Is(e, ErrCapacity) {
		t.Fatal(e)
	}
	if call("/v3/quote?symbols=700.HK") != 429 || provider.pulls != 2 || svc.Budget()["pulls_used"] != 2 {
		t.Fatal("budgets diverged")
	}
}

func TestQuoteServiceStreamCleanup(t *testing.T) {
	p := DefaultQuotePolicy()
	p.StreamStartsPerWindow = 2
	p.StreamLifetime = time.Second
	provider := &fake{}
	h := New(provider, 4, 4)
	defer h.Close()
	svc, e := NewQuoteService(h, p)
	if e != nil {
		t.Fatal(e)
	}
	ctx := context.Background()
	e = svc.Stream(ctx, []string{"AAPL.US", "MSFT.US"}, func(c context.Context, ch <-chan Event) error {
		if _, ok := c.Deadline(); !ok {
			t.Error("missing stream deadline")
		}
		h.Publish(Quote{Symbol: "AAPL.US", Last: "10", EventAt: time.Now().UnixMilli()})
		select {
		case ev := <-ch:
			if ev.Quote.Symbol != "AAPL.US" {
				t.Error(ev)
			}
		case <-c.Done():
			t.Error("missing push")
		}
		return nil
	})
	if e != nil {
		t.Fatal(e)
	}
	if svc.Budget()["active_streams"] != 0 || svc.Budget()["stream_starts_used"] != 2 || h.Status()["clients"] != 0 || provider.unsub != 2 {
		t.Fatal("stream not drained", svc.Budget())
	}
	if e = svc.Stream(ctx, []string{"AAPL.US"}, func(context.Context, <-chan Event) error { t.Error("exhausted budget admitted"); return nil }); !errors.Is(e, ErrCapacity) {
		t.Fatal(e)
	}
}

type blockingQuoteProvider struct {
	fake
	entered, canceled, release chan struct{}
}

func (p *blockingQuoteProvider) Quotes(ctx context.Context, _ []string) ([]Quote, error) {
	close(p.entered)
	<-ctx.Done()
	close(p.canceled)
	<-p.release
	return nil, ctx.Err()
}

func TestQuoteServiceDrainRetainsInFlightCall(t *testing.T) {
	p := &blockingQuoteProvider{entered: make(chan struct{}), canceled: make(chan struct{}), release: make(chan struct{})}
	h := New(p, 4, 4)
	defer h.Close()
	life, cancel := context.WithCancel(context.Background())
	defer cancel()
	svc, e := NewQuoteServiceContext(life, h, DefaultQuotePolicy())
	if e != nil {
		t.Fatal(e)
	}
	defer func() {
		select {
		case <-p.release:
		default:
			close(p.release)
		}
		svc.Drain()
	}()
	pull := make(chan error, 1)
	go func() { _, e := svc.Pull(context.Background(), []string{"AAPL.US"}); pull <- e }()
	select {
	case <-p.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("pull not admitted")
	}
	drain := make(chan struct{})
	go func() { svc.Drain(); close(drain) }()
	select {
	case <-p.canceled:
	case <-time.After(2 * time.Second):
		t.Fatal("drain did not cancel call")
	}
	if _, e = svc.Pull(context.Background(), []string{"MSFT.US"}); !errors.Is(e, ErrClosed) {
		t.Fatal("late admission", e)
	}
	select {
	case <-drain:
		t.Fatal("drain completed before upstream return")
	default:
	}
	close(p.release)
	select {
	case e = <-pull:
		if !errors.Is(e, context.Canceled) {
			t.Fatal(e)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("pull did not return")
	}
	select {
	case <-drain:
	case <-time.After(2 * time.Second):
		t.Fatal("drain not completed")
	}
	if svc.Budget()["active_pulls"] != 0 {
		t.Fatal("budget slot leaked")
	}
}
