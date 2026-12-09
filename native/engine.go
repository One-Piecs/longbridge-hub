package native

import (
	"context"
	"sync"

	"github.com/One-Piecs/longbridge-hub/v3/internal/engine"
	"github.com/One-Piecs/longbridge-hub/v3/owner"
)

type State string

const (
	StateNew          State = "new"
	StateStarting     State = "starting"
	StateRunning      State = "ok"
	StateAuthRequired State = "auth_required"
	StateClosing      State = "closing"
	StateClosed       State = "closed"
)

type Status struct {
	State            State
	HistoryAvailable bool
	FactorsAvailable bool
}

// Engine is a single-use owner. Construct it with New; do not copy it.
// The only goroutine that owns engine.Run joins all borrowed public calls
// before returning its Session to the shared resource lifecycle.
type Engine struct {
	opts        engine.Options
	factory     engine.Factory
	mu          sync.Mutex
	state       State
	life        context.Context
	cancel      context.CancelFunc
	session     engine.Session
	active      sync.WaitGroup
	ready, done chan struct{}
	err         error
}

// New validates configuration without creating files or contacting upstream.
// Authorized startup requires a verified isolated SDK build. Missing cached
// authorization is reported by Start as auth_required, never interactive login.
func New(c Config) (*Engine, error) {
	o, err := options(c)
	if err != nil {
		return nil, err
	}
	lock, err := owner.DefaultProviderLockDir()
	if err != nil {
		return nil, err
	}
	o.ProviderLockDir = lock
	factory, err := providerFactory(c, lock)
	if err != nil {
		return nil, err
	}
	return newEngine(o, factory), nil
}

// The factory seam is private: application code cannot bypass ownership,
// retention authorization or SDK isolation with an arbitrary provider.
func newEngine(o engine.Options, f engine.Factory) *Engine {
	return &Engine{opts: o, factory: f, state: StateNew, ready: make(chan struct{}), done: make(chan struct{})}
}

// Start waits for readiness or startup error. Its context owns the entire
// lifetime. Cancellation may return before cleanup completes; wait for Done
// or Close before assuming ownership has been released.
func (e *Engine) Start(ctx context.Context) error {
	if ctx == nil {
		return ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	e.mu.Lock()
	if e.state != StateNew {
		e.mu.Unlock()
		return ErrAlreadyUsed
	}
	e.life, e.cancel = context.WithCancel(ctx)
	e.state = StateStarting
	life := e.life
	e.mu.Unlock()
	go e.run(life)
	select {
	case <-e.ready:
		if err := ctx.Err(); err != nil {
			return err
		}
		e.mu.Lock()
		defer e.mu.Unlock()
		if e.state == StateRunning || e.state == StateAuthRequired {
			return nil
		}
		if e.err != nil {
			return e.err
		}
		return ErrClosed
	case <-e.done:
		e.mu.Lock()
		defer e.mu.Unlock()
		if e.err != nil {
			return e.err
		}
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *Engine) run(ctx context.Context) {
	err := engine.Run(ctx, e.opts, nil, e.factory, func(ctx context.Context, s engine.Session) error {
		e.mu.Lock()
		if e.state != StateStarting || ctx.Err() != nil {
			e.mu.Unlock()
			return ctx.Err()
		}
		e.session = s
		e.state = State(s.State)
		close(e.ready)
		e.mu.Unlock()
		<-ctx.Done()
		e.mu.Lock()
		e.state = StateClosing
		e.session = engine.Session{}
		e.mu.Unlock()
		e.active.Wait()
		return nil
	})
	e.cancel()
	e.mu.Lock()
	e.err = err
	e.state = StateClosed
	e.session = engine.Session{}
	close(e.done)
	e.mu.Unlock()
}

func (e *Engine) Ready() <-chan struct{} { return e.ready }
func (e *Engine) Done() <-chan struct{}  { return e.done }
func (e *Engine) Status() Status {
	e.mu.Lock()
	defer e.mu.Unlock()
	state := e.state
	if e.life != nil && e.life.Err() != nil && state != StateClosed {
		state = StateClosing
	}
	s := Status{State: state}
	if state == StateRunning {
		s.HistoryAvailable = e.session.HistoryService != nil
		s.FactorsAvailable = e.session.Factors != nil
	}
	return s
}

// Wait waits for actual completion and reports startup or shutdown errors.
func (e *Engine) Wait(ctx context.Context) error {
	if ctx == nil {
		return ErrInvalid
	}
	select {
	case <-e.done:
		e.mu.Lock()
		defer e.mu.Unlock()
		return e.err
	default:
	}
	select {
	case <-e.done:
		e.mu.Lock()
		defer e.mu.Unlock()
		return e.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close cancels once and waits for all admitted work, provider cleanup and
// owner release. Timeout means the owner may still be active.
func (e *Engine) Close(ctx context.Context) error {
	if ctx == nil {
		return ErrInvalid
	}
	e.mu.Lock()
	if e.state == StateNew {
		e.state = StateClosed
		close(e.done)
	}
	if e.state != StateClosed {
		e.state = StateClosing
		e.cancel()
	}
	e.mu.Unlock()
	return e.Wait(ctx)
}

func (e *Engine) borrow(ctx context.Context, allowAuthRequired bool) (engine.Session, func(), error) {
	if ctx == nil {
		return engine.Session{}, nil, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return engine.Session{}, nil, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.state == StateNew || e.state == StateStarting {
		return engine.Session{}, nil, ErrNotReady
	}
	if e.state == StateClosed || e.state == StateClosing || e.life.Err() != nil {
		return engine.Session{}, nil, ErrClosed
	}
	if e.state == StateAuthRequired && !allowAuthRequired {
		return engine.Session{}, nil, ErrAuthRequired
	}
	e.active.Add(1)
	return e.session, e.active.Done, nil
}
