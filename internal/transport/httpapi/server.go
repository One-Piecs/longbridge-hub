// Package httpapi owns the HTTP server lifecycle. It does not own market
// state, upstream connections or persistence.
package httpapi

import (
	"context"
	"net"
	"net/http"
	"sync"
	"time"
)

// Drain admissions before closing persistence. Shutdown does not wait
// for hijacked WebSockets; track handler lifetime explicitly as well.
type drainingHandler struct {
	mu     sync.Mutex
	closed bool
	active sync.WaitGroup
	next   http.Handler
}

func (d *drainingHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		http.Error(w, "service closing", http.StatusServiceUnavailable)
		return
	}
	d.active.Add(1)
	d.mu.Unlock()
	defer d.active.Done()
	d.next.ServeHTTP(w, r)
}
func (d *drainingHandler) stop() {
	d.mu.Lock()
	d.closed = true
	d.mu.Unlock()
}
func Serve(ctx context.Context, listener net.Listener, handler http.Handler) error {
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	drain := &drainingHandler{next: handler}
	srv := &http.Server{
		Addr: listener.Addr().String(), Handler: drain,
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
		IdleTimeout: 60 * time.Second,
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		<-ctx.Done()
		drain.stop()
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if srv.Shutdown(c) != nil {
			_ = srv.Close()
		}
	}()
	e := srv.Serve(listener)
	stop()
	<-done
	// If a buggy handler ignores cancellation, keep the owner and storage
	// until it exits. Close(ctx) may time out but never claims release.
	drain.active.Wait()
	if e == http.ErrServerClosed {
		return nil
	}
	return e
}
