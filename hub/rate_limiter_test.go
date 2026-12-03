package hub

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPriorityRateLimiterPriorityAndConcurrency(t *testing.T) {
	limiter := NewPriorityRateLimiter(RateLimiterOptions{
		RatePerSec:    100,
		Burst:         10,
		MaxConcurrent: 1,
		MaxQueueSize:  20,
	})
	defer limiter.Close()

	var mu sync.Mutex
	var order []string
	var active atomic.Int32
	var maxSeen atomic.Int32

	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})

	var wg sync.WaitGroup
	wg.Go(func() {
		_, err := limiter.Do(t.Context(), PriorityLow, "first", func(context.Context) (any, error) {
			close(firstStarted)
			cur := active.Add(1)
			for {
				prev := maxSeen.Load()
				if cur <= prev || maxSeen.CompareAndSwap(prev, cur) {
					break
				}
			}
			<-releaseFirst
			mu.Lock()
			order = append(order, "first")
			mu.Unlock()
			active.Add(-1)
			return nil, nil
		})
		if err != nil {
			t.Errorf("first failed: %v", err)
		}
	})

	<-firstStarted

	lowQueued := make(chan struct{})
	wg.Go(func() {
		close(lowQueued)
		_, err := limiter.Do(t.Context(), PriorityLow, "low-1", func(context.Context) (any, error) {
			cur := active.Add(1)
			if cur > maxSeen.Load() {
				maxSeen.Store(cur)
			}
			mu.Lock()
			order = append(order, "low-1")
			mu.Unlock()
			active.Add(-1)
			return nil, nil
		})
		if err != nil {
			t.Errorf("low-1 failed: %v", err)
		}
	})
	<-lowQueued
	// Ensure low-1 has entered the queue before queueing high-1.
	for limiter.Stats().QueuedLow == 0 {
		time.Sleep(time.Millisecond)
	}

	wg.Go(func() {
		_, err := limiter.Do(t.Context(), PriorityHigh, "high-1", func(context.Context) (any, error) {
			cur := active.Add(1)
			if cur > maxSeen.Load() {
				maxSeen.Store(cur)
			}
			mu.Lock()
			order = append(order, "high-1")
			mu.Unlock()
			active.Add(-1)
			return nil, nil
		})
		if err != nil {
			t.Errorf("high-1 failed: %v", err)
		}
	})
	for limiter.Stats().QueuedHigh == 0 {
		time.Sleep(time.Millisecond)
	}

	close(releaseFirst)
	wg.Wait()

	if maxSeen.Load() != 1 {
		t.Fatalf("expected maxConcurrent=1, observed %d", maxSeen.Load())
	}
	want := []string{"first", "high-1", "low-1"}
	if !reflect.DeepEqual(order, want) {
		t.Fatalf("execution order = %v, want %v", order, want)
	}
}

func TestPriorityRateLimiterQueueOverflowAnd301606Backoff(t *testing.T) {
	fakeNow := time.UnixMilli(10_000)
	limiter := NewPriorityRateLimiter(RateLimiterOptions{
		RatePerSec:    100,
		Burst:         10,
		MaxConcurrent: 1,
		MaxQueueSize:  1,
		Now:           func() time.Time { return fakeNow },
	})
	defer limiter.Close()

	gate := make(chan struct{})
	runningStarted := make(chan struct{})
	runningDone := make(chan error, 1)
	go func() {
		_, err := limiter.Do(t.Context(), PriorityHigh, "running", func(context.Context) (any, error) {
			close(runningStarted)
			<-gate
			return "ok", nil
		})
		runningDone <- err
	}()
	<-runningStarted

	queuedErr := make(chan error, 1)
	go func() {
		_, err := limiter.Do(t.Context(), PriorityHigh, "301606", func(context.Context) (any, error) {
			return nil, NewUpstreamHubError(429, "UPSTREAM_RATE_LIMITED", "301606 rate limit", 301606)
		})
		queuedErr <- err
	}()
	for limiter.Stats().QueuedHigh == 0 {
		time.Sleep(time.Millisecond)
	}

	// Queue maxQueueSize=1 is full; next task must immediately fail with 429 HUB_QUEUE_FULL.
	_, err := limiter.Do(t.Context(), PriorityHigh, "overflow", func(context.Context) (any, error) {
		return "overflow", nil
	})
	hubErr, ok := errors.AsType[*HubError](err)
	if !ok || hubErr.Status != 429 || hubErr.Code != "HUB_QUEUE_FULL" {
		t.Fatalf("expected 429 HUB_QUEUE_FULL, got %v", err)
	}

	close(gate)
	if err := <-runningDone; err != nil {
		t.Fatalf("running task error: %v", err)
	}
	qErr := <-queuedErr
	qHubErr, ok := errors.AsType[*HubError](qErr)
	if !ok || !qHubErr.HasUpstreamCode(301606) {
		t.Fatalf("expected 301606 HubError, got %v", qErr)
	}

	stats := limiter.Stats()
	if stats.TotalRateLimited != 1 {
		t.Fatalf("TotalRateLimited = %d, want 1", stats.TotalRateLimited)
	}
	if stats.BackoffUntil <= fakeNow.UnixMilli() {
		t.Fatalf("BackoffUntil = %d, expected > %d", stats.BackoffUntil, fakeNow.UnixMilli())
	}
}

func TestPriorityRateLimiterRecoversTaskPanic(t *testing.T) {
	limiter := NewPriorityRateLimiter(RateLimiterOptions{
		RatePerSec:    100,
		Burst:         10,
		MaxConcurrent: 1,
		MaxQueueSize:  4,
	})
	defer limiter.Close()

	_, err := limiter.Do(t.Context(), PriorityHigh, "panicking-task", func(context.Context) (any, error) {
		var p *int
		_ = *p
		return nil, nil
	})
	hubErr, ok := errors.AsType[*HubError](err)
	if !ok || hubErr.Status != 500 || hubErr.Code != "INTERNAL_PANIC" {
		t.Fatalf("expected 500 INTERNAL_PANIC HubError, got %v", err)
	}
	if got := limiter.Stats().InFlight; got != 0 {
		t.Fatalf("InFlight after panic = %d, want 0", got)
	}

	val, err := limiter.Do(t.Context(), PriorityHigh, "healthy-task", func(context.Context) (any, error) {
		return "ok", nil
	})
	if err != nil {
		t.Fatalf("subsequent task failed after panic: %v", err)
	}
	if val != "ok" {
		t.Fatalf("subsequent task value = %v, want ok", val)
	}
}
