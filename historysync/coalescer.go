package historysync

import (
	"context"
	"sync"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

type flightKey struct {
	dataset string
	want    storage.Interval
	age     time.Duration
}
type flight struct {
	done     chan struct{}
	promote  chan struct{}
	cancel   context.CancelFunc
	waiters  int
	promoted bool
	result   Result
	err      error
}

// Coalescer shares only concurrent exact requests. Caller cancellation does not
// cancel other waiters. The owner must Close it before closing Engine dependencies.
// The shared deadline starts at first admission and is never extended by joins.
type Coalescer struct {
	engine          *Engine
	mu              sync.Mutex
	wg              sync.WaitGroup
	flights         map[flightKey]*flight
	closed          bool
	waiters, low    int
	started, joined uint64
	timeout         time.Duration
}

type FlightStats struct {
	Active  int    `json:"active_flights"`
	Waiters int    `json:"waiters"`
	Started uint64 `json:"started_total"`
	Joined  uint64 `json:"joined_total"`
}

func NewCoalescer(e *Engine, timeout time.Duration) (*Coalescer, error) {
	if e == nil || timeout <= 0 || timeout > time.Minute {
		return nil, hub.ErrInvalid
	}
	return &Coalescer{engine: e, flights: make(map[flightKey]*flight), timeout: timeout}, nil
}
func (c *Coalescer) Stats() FlightStats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return FlightStats{len(c.flights), c.waiters, c.started, c.joined}
}
func (c *Coalescer) Close() {
	c.mu.Lock()
	c.closed = true
	for _, f := range c.flights {
		f.cancel()
	}
	c.mu.Unlock()
	c.wg.Wait()
}
func (c *Coalescer) Fill(ctx context.Context, d storage.Dataset, want storage.Interval) (Result, error) {
	return c.FillWithPriority(ctx, d, want, 0, PriorityInteractive)
}
func (c *Coalescer) FillWithMaxAge(ctx context.Context, d storage.Dataset, want storage.Interval, age time.Duration) (Result, error) {
	return c.FillWithPriority(ctx, d, want, age, PriorityInteractive)
}
func (c *Coalescer) FillWithPriority(ctx context.Context, d storage.Dataset, want storage.Interval, age time.Duration, p Priority) (Result, error) {
	key, err := d.Key()
	if err != nil {
		return Result{}, err
	}
	if _, err = storage.MissingRanges(want, nil); err != nil {
		return Result{}, err
	}
	if age < 0 || age > 24*time.Hour || (p != PriorityInteractive && p != PriorityPrefetch) {
		return Result{}, hub.ErrInvalid
	}
	if err = ctx.Err(); err != nil {
		return Result{}, err
	}
	d.Symbol, _ = hub.Normalize(d.Symbol)
	k := flightKey{key, want, age}
	c.mu.Lock()
	limit := c.engine.cfg.MaxPending
	if c.closed {
		c.mu.Unlock()
		return Result{}, context.Canceled
	}
	if c.waiters >= limit || (p == PriorityPrefetch && c.low >= limit-1) {
		c.mu.Unlock()
		return Result{}, ErrBusy
	}
	f := c.flights[k]
	joined := f != nil
	if f != nil && f.waiters == 0 {
		c.mu.Unlock()
		return Result{}, ErrBusy
	}
	if f == nil {
		if len(c.flights) >= limit {
			c.mu.Unlock()
			return Result{}, ErrBusy
		}
		work, cancel := context.WithTimeout(context.Background(), c.timeout)
		f = &flight{done: make(chan struct{}), promote: make(chan struct{}), cancel: cancel}
		c.flights[k] = f
		c.started++
		c.wg.Add(1)
		go func(f *flight) {
			defer c.wg.Done()
			r, err := c.engine.fillWithPromotion(work, d, want, age, p, f.promote)
			cancel()
			c.mu.Lock()
			f.result, f.err = r, err
			delete(c.flights, k)
			close(f.done)
			c.mu.Unlock()
		}(f)
	} else {
		c.joined++
	}
	if p == PriorityInteractive && !f.promoted {
		f.promoted = true
		close(f.promote)
	}
	f.waiters++
	c.waiters++
	if p == PriorityPrefetch {
		c.low++
	}
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		f.waiters--
		c.waiters--
		if p == PriorityPrefetch {
			c.low--
		}
		if f.waiters == 0 {
			f.cancel()
		}
	}()
	select {
	case <-ctx.Done():
		return Result{}, ctx.Err()
	case <-f.done:
		if err := ctx.Err(); err != nil {
			return Result{}, err
		}
		r := f.result
		r.Joined = joined
		// Avoid mutable slice sharing between callers, preserving nil vs empty.
		if r.Missing != nil {
			r.Missing = append([]storage.Interval{}, r.Missing...)
		}
		if r.RefreshPending != nil {
			r.RefreshPending = append([]storage.Interval{}, r.RefreshPending...)
		}
		return r, f.err
	}
}
