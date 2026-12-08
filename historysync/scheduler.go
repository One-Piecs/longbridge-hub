package historysync

import (
	"context"
	"sync"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

type Priority string

const (
	PriorityInteractive Priority = "interactive"
	PriorityPrefetch    Priority = "prefetch"
	interactiveBurst             = 4
)

// pageLane serializes planning, dispatch and commit, with FIFO per class.
// Four interactive grants while prefetch waits are followed by a prefetch grant.
// It has no worker goroutine; all waiters belong to admitted Fill calls.
type pageLane struct {
	mu        sync.Mutex
	busy      bool
	high, low []*pageWaiter
	burst     int
}
type pageWaiter struct {
	ready   chan struct{}
	granted bool
	promote <-chan struct{}
}

func (l *pageLane) acquire(ctx context.Context, p Priority) error {
	return l.acquirePromotable(ctx, p, nil)
}

func (l *pageLane) acquirePromotable(ctx context.Context, p Priority, promote <-chan struct{}) error {
	if p != PriorityInteractive && p != PriorityPrefetch {
		return hub.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-promote:
		p = PriorityInteractive
		promote = nil
	default:
	}
	w := &pageWaiter{ready: make(chan struct{}), promote: promote}
	l.mu.Lock()
	if p == PriorityInteractive {
		l.high = append(l.high, w)
	} else {
		l.low = append(l.low, w)
	}
	l.dispatch()
	l.mu.Unlock()
	select {
	case <-w.ready:
		if err := ctx.Err(); err != nil {
			l.release()
			return err
		}
		return nil
	case <-ctx.Done():
		l.mu.Lock()
		if w.granted {
			l.busy = false
			l.dispatch()
		} else {
			for _, q := range []*[]*pageWaiter{&l.high, &l.low} {
				for i, v := range *q {
					if v == w {
						copy((*q)[i:], (*q)[i+1:])
						(*q)[len(*q)-1] = nil
						*q = (*q)[:len(*q)-1]
						break
					}
				}
			}
		}
		l.mu.Unlock()
		return ctx.Err()
	}
}

// dispatch requires mu. No grant is counted when the lane is still occupied.
func (l *pageLane) dispatch() {
	if l.busy {
		return
	}
	// Inspect promotions before selecting a grant, not in a racing waiter.
	keep := l.low[:0]
	for _, w := range l.low {
		select {
		case <-w.promote:
			l.high = append(l.high, w)
		default:
			keep = append(keep, w)
		}
	}
	clear(l.low[len(keep):])
	l.low = keep
	var q *[]*pageWaiter
	if len(l.low) > 0 && (len(l.high) == 0 || l.burst >= interactiveBurst) {
		q = &l.low
		l.burst = 0
	} else if len(l.high) > 0 {
		q = &l.high
		if len(l.low) > 0 {
			l.burst++
		} else {
			l.burst = 0
		}
	} else {
		l.burst = 0
		return
	}
	w := (*q)[0]
	(*q)[0] = nil
	*q = (*q)[1:]
	w.granted = true
	l.busy = true
	close(w.ready)
}
func (l *pageLane) release() { l.mu.Lock(); defer l.mu.Unlock(); l.busy = false; l.dispatch() }
func (l *pageLane) idle() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return !l.busy && len(l.high) == 0 && len(l.low) == 0
}
