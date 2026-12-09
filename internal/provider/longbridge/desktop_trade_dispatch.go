package longbridge

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/longbridge/openapi-go/quote"
)

const desktopTradeQueue = 32

type tradeTransport interface {
	HubTradeEpoch(context.Context) (<-chan struct{}, error)
	HubSubscribeTrade(context.Context, string) error
	HubUnsubscribeTrade(context.Context, string) error
}

type tradeLease struct {
	epoch     <-chan struct{}
	queue     chan hub.TradeBatch
	failed    chan struct{}
	acked     bool
	invalid   bool
	onInvalid func()
}

// Only this dispatcher owns native desktop trade subscriptions. One lease
// per symbol, with bounded queues; no consumer executes on the SDK callback.
type tradeDispatcher struct {
	mu     sync.Mutex
	wire   tradeTransport
	active map[string]*tradeLease
	dirty  map[string]bool
	fanout *tradeFanout
}

func newTradeDispatcher(wire tradeTransport) *tradeDispatcher {
	d := &tradeDispatcher{wire: wire, active: make(map[string]*tradeLease), dirty: make(map[string]bool)}
	d.fanout = newTradeFanout(d)
	return d
}

func signalTradeFailure(l *tradeLease) {
	if !l.invalid {
		l.invalid = true
		close(l.failed)
		if l.onInvalid != nil {
			l.onInvalid()
		}
	}
}

func tradeEpochClosed(epoch <-chan struct{}) bool {
	select {
	case <-epoch:
		return true
	default:
		return false
	}
}

func (d *tradeDispatcher) push(raw *quote.PushTrade) {
	// Capture the callback's lease before conversion; never look up a
	// replacement lease after copying the provider batch.
	received := time.Now()
	d.mu.Lock()
	defer d.mu.Unlock()
	if raw == nil {
		for _, l := range d.active {
			signalTradeFailure(l)
		}
		return
	}
	symbol, err := hub.Normalize(raw.Symbol)
	if err != nil {
		for _, l := range d.active {
			signalTradeFailure(l)
		}
		return
	}
	l := d.active[symbol]
	if l == nil || l.invalid || !l.acked || tradeEpochClosed(l.epoch) {
		return
	}
	batch, err := DesktopTradeBatch(raw, received)
	if err != nil {
		signalTradeFailure(l)
		return
	}
	select {
	case l.queue <- batch:
	default:
		signalTradeFailure(l)
	}
}

func (d *tradeDispatcher) stream(ctx context.Context, symbol string, consume func(hub.TradeBatch) error) error {
	return d.streamEpoch(ctx, symbol, nil, nil, consume)
}

func (d *tradeDispatcher) streamEpoch(ctx context.Context, symbol string, expected <-chan struct{}, onInvalid func(), consume func(hub.TradeBatch) error) (result error) {
	if ctx == nil || consume == nil {
		return hub.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	symbol, err := hub.Normalize(symbol)
	if err != nil {
		return err
	}
	epoch, err := d.wire.HubTradeEpoch(ctx)
	if err != nil || epoch == nil || tradeEpochClosed(epoch) || (expected != nil && epoch != expected) {
		return hub.ErrTradeInterrupted
	}
	l := &tradeLease{epoch: epoch, queue: make(chan hub.TradeBatch, desktopTradeQueue), failed: make(chan struct{}), onInvalid: onInvalid}
	d.mu.Lock()
	if d.active[symbol] != nil {
		d.mu.Unlock()
		return hub.ErrCapacity
	}
	d.active[symbol] = l
	needsCleanup := d.dirty[symbol]
	d.mu.Unlock()
	attempted := false
	defer func() {
		d.mu.Lock()
		signalTradeFailure(l)
		d.mu.Unlock()
		// Hold ownership until cleanup returns. A failed or ambiguous RPC
		// is remembered; a later lease must clean it before subscribing.
		clean := !attempted && !needsCleanup
		if attempted || needsCleanup {
			call, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			cleanupEpoch, e := d.wire.HubTradeEpoch(call)
			if e == nil && cleanupEpoch != nil && !tradeEpochClosed(cleanupEpoch) {
				e = d.wire.HubUnsubscribeTrade(call, symbol)
				clean = e == nil && !tradeEpochClosed(cleanupEpoch)
			}
			cancel()
			if !clean {
				result = errors.Join(result, hub.ErrTradeInterrupted)
			}
		}
		d.mu.Lock()
		if clean {
			delete(d.dirty, symbol)
		} else {
			d.dirty[symbol] = true
		}
		delete(d.active, symbol)
		d.mu.Unlock()
	}()
	if needsCleanup {
		call, cancel := context.WithTimeout(ctx, 5*time.Second)
		err = d.wire.HubUnsubscribeTrade(call, symbol)
		cancel()
		if err != nil || tradeEpochClosed(epoch) {
			return hub.ErrTradeInterrupted
		}
		needsCleanup = false
	}
	attempted = true
	call, cancel := context.WithTimeout(ctx, 8*time.Second)
	err = d.wire.HubSubscribeTrade(call, symbol)
	cancel()
	if err != nil {
		return ClassifyPermissionProbeError(err)
	}
	d.mu.Lock()
	if l.invalid || tradeEpochClosed(epoch) || ctx.Err() != nil {
		d.mu.Unlock()
		return hub.ErrTradeInterrupted
	}
	l.acked = true
	d.mu.Unlock()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-epoch:
			return hub.ErrTradeInterrupted
		case <-l.failed:
			return hub.ErrTradeInterrupted
		case batch := <-l.queue:
			// A ready data channel must not win over an already observed
			// cancellation or invalidation.
			if err := ctx.Err(); err != nil {
				return err
			}
			if tradeEpochClosed(epoch) || tradeEpochClosed(l.failed) {
				return hub.ErrTradeInterrupted
			}
			if err := consume(batch); err != nil {
				return err
			}
		}
	}
}
