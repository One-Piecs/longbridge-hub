package longbridge

import (
	"context"
	"errors"
	"sync"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

const maxTradeConsumers = 32

type tradeConsumer struct {
	queue  chan hub.TradeBatch
	failed chan struct{}
}

type sharedTradeLease struct {
	epoch       <-chan struct{}
	done        chan struct{}
	invalid     chan struct{}
	invalidOnce sync.Once
	cancel      context.CancelFunc
	members     map[*tradeConsumer]struct{}
	closing     bool
	err         error
}

func (g *sharedTradeLease) invalidate() {
	g.invalidOnce.Do(func() { close(g.invalid) })
}

// tradeFanout shares exactly one wire subscription per symbol. A consumer's
// cancellation or slow queue must not cancel another consumer. The last
// consumer joins the wire worker, including its unsubscribe, before return.
type tradeFanout struct {
	mu     sync.Mutex
	source *tradeDispatcher
	groups map[string]*sharedTradeLease
}

func newTradeFanout(source *tradeDispatcher) *tradeFanout {
	return &tradeFanout{source: source, groups: make(map[string]*sharedTradeLease)}
}

func (f *tradeFanout) stream(ctx context.Context, symbol string, consume func(hub.TradeBatch) error) (result error) {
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
	epoch, err := f.source.wire.HubTradeEpoch(ctx)
	if err != nil || epoch == nil || tradeEpochClosed(epoch) {
		return hub.ErrTradeInterrupted
	}
	member := &tradeConsumer{queue: make(chan hub.TradeBatch, desktopTradeQueue), failed: make(chan struct{})}
	f.mu.Lock()
	g := f.groups[symbol]
	if g == nil {
		// The shared worker is owned by the group, not the first consumer.
		// All admitted callers are drained by QuoteService on engine close.
		life, cancel := context.WithCancel(context.Background())
		g = &sharedTradeLease{epoch: epoch, done: make(chan struct{}), invalid: make(chan struct{}), cancel: cancel, members: make(map[*tradeConsumer]struct{})}
		f.groups[symbol] = g
		g.members[member] = struct{}{}
		go f.run(life, symbol, g)
	} else {
		if g.closing || g.epoch != epoch || tradeEpochClosed(g.epoch) || tradeEpochClosed(g.invalid) {
			f.mu.Unlock()
			return hub.ErrTradeInterrupted
		}
		if len(g.members) >= maxTradeConsumers {
			f.mu.Unlock()
			return hub.ErrCapacity
		}
		g.members[member] = struct{}{}
	}
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		delete(g.members, member)
		last := len(g.members) == 0
		if last {
			g.closing = true
			g.cancel()
		}
		f.mu.Unlock()
		if last {
			<-g.done
			f.mu.Lock()
			if f.groups[symbol] == g {
				delete(f.groups, symbol)
			}
			err := g.err
			f.mu.Unlock()
			if err != nil && (!errors.Is(err, context.Canceled) || errors.Is(err, hub.ErrTradeInterrupted)) {
				result = errors.Join(result, err)
			}
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-g.epoch:
			return hub.ErrTradeInterrupted
		case <-g.done:
			return g.err
		case <-g.invalid:
			// Invalidate buffered data before unsubscribe completes, but
			// preserve the provider error once the worker has joined.
			select {
			case <-g.done:
				return g.err
			case <-ctx.Done():
				return ctx.Err()
			}
		case <-member.failed:
			return hub.ErrTradeInterrupted
		case batch := <-member.queue:
			if err := ctx.Err(); err != nil {
				return err
			}
			if tradeEpochClosed(g.epoch) || tradeEpochClosed(g.done) || tradeEpochClosed(g.invalid) || tradeEpochClosed(member.failed) {
				return hub.ErrTradeInterrupted
			}
			if err := consume(batch); err != nil {
				return err
			}
		}
	}
}

func (f *tradeFanout) run(ctx context.Context, symbol string, g *sharedTradeLease) {
	err := f.source.streamEpoch(ctx, symbol, g.epoch, g.invalidate, func(batch hub.TradeBatch) error {
		f.mu.Lock()
		defer f.mu.Unlock()
		if g.closing || tradeEpochClosed(g.epoch) || tradeEpochClosed(g.invalid) {
			return hub.ErrTradeInterrupted
		}
		for member := range g.members {
			if tradeEpochClosed(member.failed) {
				continue
			}
			// Consumers own their copies. A mutating consumer cannot affect
			// another chart or research subscriber.
			copyBatch := batch
			copyBatch.Trades = append([]hub.BatchTrade(nil), batch.Trades...)
			select {
			case member.queue <- copyBatch:
			default:
				close(member.failed)
			}
		}
		return nil
	})
	f.mu.Lock()
	g.invalidate()
	g.err = err
	g.closing = true
	close(g.done)
	f.mu.Unlock()
}
