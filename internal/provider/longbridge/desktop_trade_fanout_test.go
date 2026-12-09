package longbridge

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

func waitTradeMembers(t *testing.T, f *tradeFanout, count int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		f.mu.Lock()
		g := f.groups["AAPL.US"]
		n := 0
		if g != nil {
			n = len(g.members)
		}
		f.mu.Unlock()
		if n == count {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("unexpected consumer count", count)
}

func TestTradeFanoutSharesWireAndDetachesConsumers(t *testing.T) {
	epoch := make(chan struct{})
	var subs, unsubs atomic.Int32
	d := newTradeDispatcher(tradeWireFixture{
		epoch: epoch,
		sub: func(context.Context, string) error {
			subs.Add(1)
			return nil
		},
		unsub: func(context.Context, string) error {
			unsubs.Add(1)
			return nil
		},
	})
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	a, cancelA := context.WithCancel(ctx)
	defer cancelA()
	b, cancelB := context.WithCancel(ctx)
	defer cancelB()
	aout, bout := make(chan hub.TradeBatch, 2), make(chan hub.TradeBatch, 2)
	adone, bdone := make(chan error, 1), make(chan error, 1)
	go func() {
		adone <- d.fanout.stream(a, "AAPL.US", func(v hub.TradeBatch) error {
			v.Trades[0].Price = "999"
			aout <- v
			return nil
		})
	}()
	waitTradeACK(t, d)
	go func() {
		bdone <- d.fanout.stream(b, "US:AAPL", func(v hub.TradeBatch) error {
			bout <- v
			return nil
		})
	}()
	waitTradeMembers(t, d.fanout, 2)
	d.push(rawTrade(1))
	wait := func(ch <-chan hub.TradeBatch, want string) {
		t.Helper()
		select {
		case v := <-ch:
			if v.Trades[0].Price != want {
				t.Fatal(v)
			}
		case <-ctx.Done():
			t.Fatal("missing batch")
		}
	}
	wait(aout, "999")
	wait(bout, "10.25")
	cancelA()
	select {
	case err := <-adone:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("first consumer did not stop")
	}
	if subs.Load() != 1 || unsubs.Load() != 0 {
		t.Fatal("shared lease ended early", subs.Load(), unsubs.Load())
	}
	d.push(rawTrade(2))
	wait(bout, "10.25")
	cancelB()
	select {
	case err := <-bdone:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("last consumer did not join cleanup")
	}
	if subs.Load() != 1 || unsubs.Load() != 1 {
		t.Fatal("unexpected wire churn", subs.Load(), unsubs.Load())
	}
	waitTradeMembers(t, d.fanout, 0)
}

func TestTradeFanoutDisconnectRevokesAll(t *testing.T) {
	epoch := make(chan struct{})
	d := newTradeDispatcher(tradeWireFixture{
		epoch: epoch,
		sub:   func(context.Context, string) error { return nil },
		unsub: func(context.Context, string) error { return nil },
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() {
			done <- d.fanout.stream(ctx, "AAPL.US", func(hub.TradeBatch) error { return nil })
		}()
	}
	waitTradeMembers(t, d.fanout, 2)
	waitTradeACK(t, d)
	close(epoch)
	for i := 0; i < 2; i++ {
		select {
		case err := <-done:
			if !errors.Is(err, hub.ErrTradeInterrupted) {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal("consumer survived disconnect")
		}
	}
	waitTradeMembers(t, d.fanout, 0)
}

func TestTradeFanoutSlowConsumerDoesNotInterruptHealthyConsumer(t *testing.T) {
	epoch := make(chan struct{})
	var unsubs atomic.Int32
	d := newTradeDispatcher(tradeWireFixture{
		epoch: epoch,
		sub:   func(context.Context, string) error { return nil },
		unsub: func(context.Context, string) error {
			unsubs.Add(1)
			return nil
		},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	entered := make(chan struct{})
	release := make(chan struct{})
	defer func() {
		if !tradeEpochClosed(release) {
			close(release)
		}
	}()
	slowDone, fastDone := make(chan error, 1), make(chan error, 1)
	fastCtx, stopFast := context.WithCancel(ctx)
	defer stopFast()
	fastOut := make(chan int64, 1)
	go func() {
		slowDone <- d.fanout.stream(ctx, "AAPL.US", func(hub.TradeBatch) error {
			close(entered)
			<-release
			return nil
		})
	}()
	waitTradeACK(t, d)
	go func() {
		fastDone <- d.fanout.stream(fastCtx, "AAPL.US", func(b hub.TradeBatch) error {
			fastOut <- b.Sequence
			return nil
		})
	}()
	waitTradeMembers(t, d.fanout, 2)
	for i := int64(1); i <= desktopTradeQueue+2; i++ {
		d.push(rawTrade(i))
		select {
		case got := <-fastOut:
			if got != i {
				t.Fatal("healthy stream sequence", got, i)
			}
		case <-ctx.Done():
			t.Fatal("healthy stream stopped")
		}
		if i == 1 {
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("slow consumer did not enter")
			}
		}
	}
	close(release)
	select {
	case err := <-slowDone:
		if !errors.Is(err, hub.ErrTradeInterrupted) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("slow consumer not revoked")
	}
	if unsubs.Load() != 0 {
		t.Fatal("healthy subscription canceled")
	}
	stopFast()
	select {
	case err := <-fastDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("healthy consumer did not drain")
	}
	if unsubs.Load() != 1 {
		t.Fatal("missing final unsubscribe")
	}
}
