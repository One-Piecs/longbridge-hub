package longbridge

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/longbridge/openapi-go/quote"
)

type tradeWireFixture struct {
	epoch <-chan struct{}
	sub   func(context.Context, string) error
	unsub func(context.Context, string) error
}

func (w tradeWireFixture) HubTradeEpoch(context.Context) (<-chan struct{}, error) {
	if tradeEpochClosed(w.epoch) {
		return nil, hub.ErrTradeInterrupted
	}
	return w.epoch, nil
}
func (w tradeWireFixture) HubSubscribeTrade(ctx context.Context, symbol string) error {
	return w.sub(ctx, symbol)
}
func (w tradeWireFixture) HubUnsubscribeTrade(ctx context.Context, symbol string) error {
	return w.unsub(ctx, symbol)
}

func rawTrade(sequence int64) *quote.PushTrade {
	return &quote.PushTrade{Symbol: "AAPL.US", Sequence: sequence, Trade: []*quote.Trade{{Price: "10.25", Volume: 3, Timestamp: time.Now().Unix(), TradeSession: quote.TradeSessionNormal}}}
}

func waitTradeACK(t *testing.T, d *tradeDispatcher) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		d.mu.Lock()
		l := d.active["AAPL.US"]
		acked := l != nil && l.acked
		d.mu.Unlock()
		if acked {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("subscription ACK not admitted")
}

func TestDesktopTradeDispatcherACKAndDisconnect(t *testing.T) {
	epoch := make(chan struct{})
	var d *tradeDispatcher
	var mu sync.Mutex
	var calls []string
	add := func(s string) {
		mu.Lock()
		defer mu.Unlock()
		calls = append(calls, s)
	}
	d = newTradeDispatcher(tradeWireFixture{
		epoch: epoch,
		sub: func(_ context.Context, s string) error {
			add("sub:" + s)
			d.push(rawTrade(1))
			return nil
		},
		unsub: func(_ context.Context, s string) error { add("unsub:" + s); return nil },
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out := make(chan hub.TradeBatch, 2)
	done := make(chan error, 1)
	go func() {
		done <- d.stream(ctx, "AAPL.US", func(b hub.TradeBatch) error { out <- b; return nil })
	}()
	waitTradeACK(t, d)
	if err := d.stream(ctx, "AAPL.US", func(hub.TradeBatch) error { return nil }); !errors.Is(err, hub.ErrCapacity) {
		t.Fatal("duplicate lease", err)
	}
	d.push(rawTrade(2))
	select {
	case b := <-out:
		if b.Sequence != 2 {
			t.Fatal("pre-ACK push admitted", b)
		}
	case <-ctx.Done():
		t.Fatal("no trade received")
	}
	close(epoch)
	d.push(rawTrade(3))
	select {
	case err := <-done:
		if !errors.Is(err, hub.ErrTradeInterrupted) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("disconnect did not revoke")
	}
	select {
	case b := <-out:
		t.Fatal("old socket data", b)
	default:
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.active["AAPL.US"] != nil || !d.dirty["AAPL.US"] {
		t.Fatal("disconnect cleanup was not fenced")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(calls) != 1 {
		t.Fatal(calls)
	}
}

func TestDesktopTradeDispatcherOverflowAndCleanup(t *testing.T) {
	epoch := make(chan struct{})
	cleaned := make(chan struct{}, 1)
	d := newTradeDispatcher(tradeWireFixture{
		epoch: epoch,
		sub:   func(context.Context, string) error { return nil },
		unsub: func(context.Context, string) error { cleaned <- struct{}{}; return nil },
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	entered := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- d.stream(ctx, "AAPL.US", func(hub.TradeBatch) error {
			close(entered)
			<-release
			return nil
		})
	}()
	waitTradeACK(t, d)
	d.push(rawTrade(1))
	select {
	case <-entered:
	case <-ctx.Done():
		close(release)
		t.Fatal("consumer did not enter")
	}
	for i := 0; i <= desktopTradeQueue; i++ {
		d.push(rawTrade(int64(i + 2)))
	}
	close(release)
	select {
	case err := <-done:
		if !errors.Is(err, hub.ErrTradeInterrupted) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("overflow did not revoke")
	}
	select {
	case <-cleaned:
	default:
		t.Fatal("cleanup not executed")
	}
}
