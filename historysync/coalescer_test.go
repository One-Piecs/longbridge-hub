package historysync

import (
	"context"
	"errors"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
	"sync/atomic"
	"testing"
	"time"
)

type flightOutcome struct {
	r   Result
	err error
}

func waitFlights(t *testing.T, ctx context.Context, c *Coalescer, n int) {
	t.Helper()
	for c.Stats().Waiters != n {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
}
func TestCoalescerSharesUnknownAndIndependentCancellation(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	e := newEngine(t, &memoryRepo{}, fetchFunc(func(c context.Context, d storage.Dataset, i storage.Interval, _ int) (Page, error) {
		calls.Add(1)
		close(entered)
		select {
		case <-release:
		case <-c.Done():
			return Page{}, c.Err()
		}
		return page(d, i, storage.CoverageUnknown), nil
	}), 4, 4)
	c, _ := NewCoalescer(e, time.Second*4)
	defer c.Close()
	first, cancel := context.WithCancel(ctx)
	defer cancel()
	a, b, z := make(chan flightOutcome, 1), make(chan flightOutcome, 1), make(chan flightOutcome, 1)
	go func() {
		r, err := c.FillWithPriority(first, dataset, interval(10, 20), 0, PriorityPrefetch)
		a <- flightOutcome{r, err}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	d := dataset
	d.Symbol = "US:AAPL"
	go func() { r, err := c.Fill(ctx, d, interval(10, 20)); b <- flightOutcome{r, err} }()
	go func() { r, err := c.Fill(ctx, dataset, interval(10, 20)); z <- flightOutcome{r, err} }()
	waitFlights(t, ctx, c, 3)
	cancel()
	if x := <-a; !errors.Is(x.err, context.Canceled) {
		t.Fatal(x)
	}
	close(release)
	x, y := <-b, <-z
	if x.err != nil || y.err != nil || !x.r.Joined || !y.r.Joined || x.r.Pages != 1 || y.r.Pages != 1 || x.r.Complete || len(x.r.Missing) != 1 || calls.Load() != 1 {
		t.Fatal(x, y, calls.Load())
	}
	x.r.Missing[0].Start = 99
	if y.r.Missing[0].Start != 10 {
		t.Fatal("shared mutable result")
	}
	if s := c.Stats(); s.Active != 0 || s.Waiters != 0 || s.Started != 1 || s.Joined != 2 {
		t.Fatal(s)
	}
}
func TestCoalescerSharesErrorAndCancelsLast(t *testing.T) {
	for _, cancelAll := range []bool{false, true} {
		t.Run(map[bool]string{false: "error", true: "cancel"}[cancelAll], func(t *testing.T) {
			ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			entered, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
			boom := errors.New("synthetic upstream error")
			e := newEngine(t, &memoryRepo{}, fetchFunc(func(c context.Context, _ storage.Dataset, _ storage.Interval, _ int) (Page, error) {
				close(entered)
				defer close(finished)
				select {
				case <-release:
					return Page{}, boom
				case <-c.Done():
					return Page{}, c.Err()
				}
			}), 4, 4)
			c, _ := NewCoalescer(e, time.Second*4)
			defer c.Close()
			wait, cancel := context.WithCancel(ctx)
			defer cancel()
			a, b := make(chan error, 1), make(chan error, 1)
			go func() { _, err := c.Fill(wait, dataset, interval(10, 20)); a <- err }()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			go func() { _, err := c.Fill(wait, dataset, interval(10, 20)); b <- err }()
			waitFlights(t, ctx, c, 2)
			want := boom
			if cancelAll {
				cancel()
				want = context.Canceled
			} else {
				close(release)
			}
			if x, y := <-a, <-b; !errors.Is(x, want) || !errors.Is(y, want) {
				t.Fatal(x, y)
			}
			select {
			case <-finished:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			c.Close()
			if s := c.Stats(); s.Active != 0 || s.Waiters != 0 || s.Started != 1 || s.Joined != 1 {
				t.Fatal(s)
			}
		})
	}
}
func TestQueuedFlightPromotion(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	e := newEngine(t, &memoryRepo{}, fetchFunc(func(c context.Context, d storage.Dataset, i storage.Interval, _ int) (Page, error) {
		return page(d, i, storage.CoverageVerified), nil
	}), 4, 5)
	c, _ := NewCoalescer(e, time.Second*4)
	defer c.Close()
	if err := e.lane.acquire(ctx, PriorityInteractive); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 3)
	go func() { _, err := c.FillWithPriority(ctx, dataset, interval(10, 20), 0, PriorityPrefetch); done <- err }()
	waitQueued(t, ctx, &e.lane, 0, 1)
	go func() { _, err := c.FillWithPriority(ctx, dataset, interval(20, 30), 0, PriorityPrefetch); done <- err }()
	waitQueued(t, ctx, &e.lane, 0, 2)
	go func() { _, err := c.Fill(ctx, dataset, interval(20, 30)); done <- err }()
	waitFlights(t, ctx, c, 3)
	// Verify selection directly under the lane lock, so the promotion cannot race a waiter.
	e.lane.mu.Lock()
	w := e.lane.low[1]
	e.lane.busy = false
	e.lane.dispatch()
	granted := w.granted
	e.lane.mu.Unlock()
	if !granted {
		t.Fatal("interactive join did not promote queued prefetch")
	}
	for i := 0; i < 3; i++ {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}
