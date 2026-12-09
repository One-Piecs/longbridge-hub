package native

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/internal/engine"
	"github.com/One-Piecs/longbridge-hub/v3/internal/entitlement"
)

type sharedStreamProvider struct {
	blockedProvider
	subs, unsubs atomic.Int32
}

func (p *sharedStreamProvider) Subscribe(context.Context, string) error { p.subs.Add(1); return nil }
func (p *sharedStreamProvider) Unsubscribe(context.Context, string) error {
	p.unsubs.Add(1)
	return nil
}

func TestNativeHTTPQuoteStreamParity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	policy := DefaultQuotePolicy()
	policy.ConcurrentStreams = 2
	policy.StreamStartsPerWindow = 2
	opts, err := options(Config{DataDir: t.TempDir(), QuotePolicy: policy})
	if err != nil {
		t.Fatal(err)
	}
	p := &sharedStreamProvider{}
	var publish func(hub.Quote)
	e := newEngine(opts, func(context.Context) (engine.Connection, error) {
		return engine.Connection{Provider: p, Permissions: entitlement.New(entitlement.Unknown("unknown"), nil), BindQuotes: func(f func(hub.Quote)) { publish = f }}, nil
	})
	defer e.Close(context.Background())
	if err = e.Start(ctx); err != nil {
		t.Fatal(err)
	}
	s, finish, err := e.borrow(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	defer finish()
	const token = "stream-parity-fixture-token"
	server := httptest.NewServer(hub.HandlerWithQuoteService(s.Quotes, token))
	defer server.Close()
	nativeCtx, stopNative := context.WithCancel(ctx)
	defer stopNative()
	ready := make(chan struct{})
	received := make(chan Event, 1)
	finished := make(chan error, 1)
	go func() {
		finished <- e.Subscribe(nativeCtx, []string{"US:AAPL"}, func(c context.Context, ch <-chan Event) error {
			close(ready)
			select {
			case v, ok := <-ch:
				if !ok {
					return errors.New("native event queue closed")
				}
				received <- v
			case <-c.Done():
				return c.Err()
			}
			<-c.Done()
			return c.Err()
		})
	}()
	select {
	case <-ready:
	case err = <-finished:
		t.Fatal("native startup", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	httpCtx, stopHTTP := context.WithCancel(ctx)
	defer stopHTTP()
	request, err := http.NewRequestWithContext(httpCtx, "GET", server.URL+"/v3/events?symbol=AAPL.US", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+token)
	response, err := server.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != 200 || p.subs.Load() != 1 {
		t.Fatal(response.StatusCode, p.subs.Load())
	}
	if err = e.Subscribe(ctx, []string{"MSFT.US"}, func(context.Context, <-chan Event) error { return nil }); !errors.Is(err, ErrCapacity) {
		t.Fatal("extra stream admitted", err)
	}
	publish(hub.Quote{Symbol: "AAPL.US", Last: "123", EventAt: 1700000000000})
	var nativeEvent, wireEvent Event
	select {
	case nativeEvent = <-received:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	reader := bufio.NewReader(response.Body)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		if strings.HasPrefix(line, "data: ") {
			if err = json.Unmarshal([]byte(strings.TrimSpace(strings.TrimPrefix(line, "data: "))), &wireEvent); err != nil {
				t.Fatal(err)
			}
			break
		}
	}
	if nativeEvent != wireEvent || nativeEvent.Quote.Last != "123" {
		t.Fatal(nativeEvent, wireEvent)
	}
	stopHTTP()
	response.Body.Close()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for s.Quotes.Budget()["active_streams"] != 1 {
		select {
		case <-ctx.Done():
			t.Fatal("HTTP consumer not drained")
		case <-ticker.C:
		}
	}
	if p.unsubs.Load() != 0 {
		t.Fatal("HTTP disconnected remaining native subscriber")
	}
	stopNative()
	select {
	case err = <-finished:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if p.subs.Load() != 1 || p.unsubs.Load() != 1 || s.Quotes.Budget()["active_streams"] != 0 || s.Market.Status()["clients"] != 0 {
		t.Fatal("subscription leak", p.subs.Load(), p.unsubs.Load(), s.Quotes.Budget())
	}
}
