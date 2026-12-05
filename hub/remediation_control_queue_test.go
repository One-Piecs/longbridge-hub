package hub

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestControlReserveBoundedAndReleasedOnCancel(t *testing.T) {
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 1, MaxQueueSize: 1})
	defer limiter.Close()
	gate := make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(gate) })
	started := make(chan struct{})
	go func() {
		_, _ = limiter.Do(t.Context(), PriorityHigh, "running", func(context.Context) (any, error) {
			close(started)
			<-gate
			return nil, nil
		})
	}()
	<-started
	historyDone := make(chan error, 1)
	go func() {
		_, err := limiter.Do(t.Context(), PriorityHigh, "history_candlesticks", func(context.Context) (any, error) { return nil, nil })
		historyDone <- err
	}()
	waitFor := func(test func() bool) {
		t.Helper()
		deadline := time.Now().Add(time.Second)
		for !test() {
			if time.Now().After(deadline) {
				t.Fatal("queued task did not arrive")
			}
			time.Sleep(time.Millisecond)
		}
	}
	waitFor(func() bool { return limiter.Stats().QueuedHigh == 1 })
	assertFull := func(label string) {
		t.Helper()
		_, err := limiter.Do(t.Context(), PriorityHigh, label, func(context.Context) (any, error) { return nil, nil })
		hubErr, ok := errors.AsType[*HubError](err)
		if !ok || hubErr.Code != "HUB_QUEUE_FULL" {
			t.Fatalf("%s: error=%v, want queue full", label, err)
		}
	}
	assertFull("ws.seed_quote")
	controlCtx, cancel := context.WithCancel(t.Context())
	controlDone := make(chan error, 1)
	go func() {
		_, err := limiter.Do(controlCtx, PriorityHigh, "ws.subscribe.quote", func(context.Context) (any, error) { return nil, nil })
		controlDone <- err
	}()
	waitFor(func() bool { return limiter.Stats().QueuedHigh == 2 })
	assertFull("ws.rollback_subscribe.quote")
	cancel()
	if err := <-controlDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled control: %v", err)
	}
	newControlDone := make(chan error, 1)
	go func() {
		_, err := limiter.Do(t.Context(), PriorityHigh, "ws.rollback_subscribe.quote", func(context.Context) (any, error) { return nil, nil })
		newControlDone <- err
	}()
	waitFor(func() bool { return limiter.Stats().QueuedHigh == 2 })
	once.Do(func() { close(gate) })
	if err := <-historyDone; err != nil {
		t.Fatalf("history task: %v", err)
	}
	if err := <-newControlDone; err != nil {
		t.Fatalf("replacement control task: %v", err)
	}
}

func TestReservedControlStillHonorsBackoff(t *testing.T) {
	var nanos atomic.Int64
	nanos.Store(time.Unix(10_000, 0).UnixNano())
	limiter := NewPriorityRateLimiter(RateLimiterOptions{
		RatePerSec: 1000, Burst: 20, MaxConcurrent: 1, MaxQueueSize: 1,
		Now: func() time.Time { return time.Unix(0, nanos.Load()) },
	})
	defer limiter.Close()
	limiter.NotifyUpstreamRateLimit()
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, err := limiter.Do(t.Context(), PriorityHigh, "ws.subscribe.quote", func(context.Context) (any, error) {
			close(started)
			return nil, nil
		})
		done <- err
	}()
	deadline := time.Now().Add(time.Second)
	for limiter.Stats().QueuedHigh != 1 {
		if time.Now().After(deadline) {
			t.Fatal("control task did not queue during backoff")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case <-started:
		t.Fatal("control task bypassed upstream backoff")
	default:
	}
	nanos.Add(int64(2 * time.Second))
	limiter.mu.Lock()
	limiter.pumpLocked()
	limiter.mu.Unlock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("control task failed after backoff: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("control task did not run after backoff")
	}
}

func TestHighPriorityTrafficDoesNotStarveLowPriority(t *testing.T) {
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 32, MaxConcurrent: 1, MaxQueueSize: 32})
	defer limiter.Close()
	gate := make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(gate) })
	started := make(chan struct{})
	go func() {
		_, _ = limiter.Do(t.Context(), PriorityHigh, "running", func(context.Context) (any, error) {
			close(started)
			<-gate
			return nil, nil
		})
	}()
	<-started
	order := make(chan string, 13)
	go func() {
		_, _ = limiter.Do(t.Context(), PriorityLow, "history", func(context.Context) (any, error) { order <- "low"; return nil, nil })
	}()
	deadline := time.Now().Add(time.Second)
	for limiter.Stats().QueuedLow != 1 {
		if time.Now().After(deadline) {
			t.Fatal("low task did not queue")
		}
		time.Sleep(time.Millisecond)
	}
	for range 12 {
		go func() {
			_, _ = limiter.Do(t.Context(), PriorityHigh, "high", func(context.Context) (any, error) { order <- "high"; return nil, nil })
		}()
	}
	deadline = time.Now().Add(time.Second)
	for limiter.Stats().QueuedHigh != 12 {
		if time.Now().After(deadline) {
			t.Fatal("high tasks did not queue")
		}
		time.Sleep(time.Millisecond)
	}
	once.Do(func() { close(gate) })
	lowIndex := -1
	for i := range 13 {
		select {
		case item := <-order:
			if item == "low" {
				lowIndex = i
			}
		case <-time.After(time.Second):
			t.Fatal("queued task did not execute")
		}
	}
	if lowIndex < 0 || lowIndex > 8 {
		t.Fatalf("low priority ran at index %d, want at most 8", lowIndex)
	}
}
