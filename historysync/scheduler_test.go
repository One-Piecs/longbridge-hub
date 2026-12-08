package historysync

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func waitQueued(t *testing.T, ctx context.Context, l *pageLane, high, low int) {
	t.Helper()
	for {
		l.mu.Lock()
		ok := len(l.high) == high && len(l.low) == low
		l.mu.Unlock()
		if ok {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("queue did not reach expected size")
		case <-time.After(time.Millisecond):
		}
	}
}

func TestPageLaneWeightedFIFO(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var l pageLane
	if err := l.acquire(ctx, PriorityInteractive); err != nil {
		t.Fatal(err)
	}
	order := make(chan int, 7)
	done := make(chan error, 7)
	submit := func(id int, p Priority) {
		go func() {
			err := l.acquire(ctx, p)
			if err == nil {
				order <- id
				l.release()
			}
			done <- err
		}()
	}
	submit(0, PriorityPrefetch)
	waitQueued(t, ctx, &l, 0, 1)
	submit(1, PriorityPrefetch)
	waitQueued(t, ctx, &l, 0, 2)
	for i := 2; i < 7; i++ {
		submit(i, PriorityInteractive)
		waitQueued(t, ctx, &l, i-1, 2)
	}
	l.release()
	for _, want := range []int{2, 3, 4, 5, 0, 6, 1} {
		select {
		case got := <-order:
			if got != want {
				t.Fatalf("got %d want %d", got, want)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	for i := 0; i < 7; i++ {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if !l.idle() {
		t.Fatal("lane leaked")
	}
}

func TestPrefetchYieldsAndReplansOverlap(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r := &memoryRepo{}
	entered, release := make(chan struct{}), make(chan struct{})
	var calls []storage.Interval
	e := newEngine(t, r, fetchFunc(func(c context.Context, d storage.Dataset, i storage.Interval, _ int) (Page, error) {
		calls = append(calls, i)
		if len(calls) == 1 {
			close(entered)
			select {
			case <-release:
			case <-c.Done():
				return Page{}, c.Err()
			}
		}
		return page(d, interval(i.Start, min(i.Start+10, i.End)), storage.CoverageVerified), nil
	}), 5, 2)
	type outcome struct {
		r   Result
		err error
	}
	low, high := make(chan outcome, 1), make(chan outcome, 1)
	go func() {
		v, err := e.FillWithPriority(ctx, dataset, interval(10, 40), 0, PriorityPrefetch)
		low <- outcome{v, err}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err := e.FillWithPriority(ctx, dataset, interval(50, 60), 0, PriorityPrefetch); !errors.Is(err, ErrBusy) {
		t.Fatal(err)
	}
	go func() { v, err := e.Fill(ctx, dataset, interval(30, 40)); high <- outcome{v, err} }()
	waitQueued(t, ctx, &e.lane, 1, 0)
	close(release)
	a, b := <-low, <-high
	if a.err != nil || b.err != nil || !a.r.Complete || !b.r.Complete || a.r.Pages != 2 || b.r.Pages != 1 {
		t.Fatalf("%+v %+v", a, b)
	}
	if !reflect.DeepEqual(calls, []storage.Interval{interval(10, 40), interval(30, 40), interval(20, 30)}) {
		t.Fatal(calls)
	}
	if !e.lane.idle() || len(e.prefetch) != 0 || len(e.admission) != 0 {
		t.Fatal("admission leak")
	}
}
