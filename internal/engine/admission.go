package engine

import (
	"context"
	"sync"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

// admission binds typed service calls to both caller and resource lifetime.
// The mutex orders closing against Add; no lock is held during resource I/O.
type admission struct {
	life   context.Context
	cancel context.CancelFunc
	mu     sync.Mutex
	closed bool
	active sync.WaitGroup
}

func newAdmission(parent context.Context) *admission {
	life, cancel := context.WithCancel(parent)
	return &admission{life: life, cancel: cancel}
}

func (a *admission) enter(parent context.Context) (context.Context, func(), error) {
	if parent == nil {
		return nil, nil, hub.ErrInvalid
	}
	if err := parent.Err(); err != nil {
		return nil, nil, err
	}
	a.mu.Lock()
	if a.closed || a.life.Err() != nil {
		a.mu.Unlock()
		return nil, nil, hub.ErrClosed
	}
	a.active.Add(1)
	a.mu.Unlock()
	ctx, cancel := context.WithCancel(parent)
	stop := context.AfterFunc(a.life, cancel)
	if a.life.Err() != nil {
		cancel()
	}
	return ctx, func() { stop(); cancel(); a.active.Done() }, nil
}

func (a *admission) drain() {
	a.mu.Lock()
	a.closed = true
	a.cancel()
	a.mu.Unlock()
	a.active.Wait()
}

func admittedCall[T any](a *admission, parent context.Context, call func(context.Context) (T, error)) (T, error) {
	var zero T
	ctx, finish, err := a.enter(parent)
	if err != nil {
		return zero, err
	}
	defer finish()
	if err = ctx.Err(); err != nil {
		return zero, err
	}
	return call(ctx)
}
