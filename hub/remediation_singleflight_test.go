package hub

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSingleflightCancelsSharedTaskAfterLastWaiter(t *testing.T) {
	sf := NewSingleflight[string]()
	ctx, cancel := context.WithCancel(t.Context())
	started := make(chan struct{})
	stopped := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, _, err := sf.Do(ctx, "key", func(shared context.Context) (string, error) {
			close(started)
			<-shared.Done()
			close(stopped)
			return "", shared.Err()
		})
		done <- err
	}()
	<-started
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("caller got %v", err)
	}
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("shared task was not canceled")
	}
	if sf.PendingCount() != 0 {
		t.Fatal("canceled call remained registered")
	}
}

func TestSingleflightPanicReleasesWaiters(t *testing.T) {
	sf := NewSingleflight[string]()
	_, _, err := sf.Do(t.Context(), "key", func(context.Context) (string, error) {
		panic("test panic")
	})
	if err == nil || sf.PendingCount() != 0 {
		t.Fatalf("panic did not finish call: error=%v pending=%d", err, sf.PendingCount())
	}
}

// H13: a long-running gateway must not accumulate inflight entries or waiters
// across many coalesced rounds, including rounds where the caller cancels.
func TestSingleflightNoLeakAcrossManyRounds(t *testing.T) {
	sf := NewSingleflight[int]()
	const rounds = 200
	for i := 0; i < rounds; i++ {
		started := make(chan struct{})
		release := make(chan struct{})
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _, _ = sf.Do(t.Context(), "round", func(context.Context) (int, error) {
				close(started)
				<-release
				return 1, nil
			})
		}()
		<-started
		close(release)
		<-done
		if got := sf.PendingCount(); got != 0 {
			t.Fatalf("round %d left %d pending calls", i, got)
		}
	}

	// Cancel just before the shared task starts repeatedly; the cancellation
	// path must deregister just like the completion path.
	for i := 0; i < rounds; i++ {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, _, err := sf.DoPriority(ctx, "cancelled", PriorityLow, func(context.Context) (int, error) {
			return 1, nil
		}); !errors.Is(err, context.Canceled) {
			t.Fatalf("round %d: expected cancellation, got %v", i, err)
		}
	}
	if got := sf.PendingCount(); got != 0 {
		t.Fatalf("cancel rounds left %d pending calls", got)
	}
}
