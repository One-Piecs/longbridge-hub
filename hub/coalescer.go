package hub

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"
)

type singleflightCall[T any] struct {
	wg  sync.WaitGroup
	val T
	err error
}

// Singleflight deduplicates concurrent in-flight requests sharing a cache key.
type Singleflight[T any] struct {
	mu       sync.Mutex
	inflight map[string]*singleflightCall[T]
}

func NewSingleflight[T any]() *Singleflight[T] {
	return &Singleflight[T]{
		inflight: make(map[string]*singleflightCall[T]),
	}
}

func (s *Singleflight[T]) Do(ctx context.Context, key string, fn func(context.Context) (T, error)) (T, bool, error) {
	s.mu.Lock()
	if existing, ok := s.inflight[key]; ok {
		s.mu.Unlock()
		done := make(chan struct{})
		go func() {
			existing.wg.Wait()
			close(done)
		}()
		select {
		case <-done:
			return existing.val, true, existing.err
		case <-ctx.Done():
			var zero T
			return zero, true, ctx.Err()
		}
	}

	call := &singleflightCall[T]{}
	call.wg.Add(1)
	s.inflight[key] = call
	s.mu.Unlock()

	val, err := fn(ctx)
	call.val = val
	call.err = err
	call.wg.Done()

	s.mu.Lock()
	if s.inflight[key] == call {
		delete(s.inflight, key)
	}
	s.mu.Unlock()

	return val, false, err
}

func (s *Singleflight[T]) PendingCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.inflight)
}

type SymbolBatcherOptions[T any] struct {
	Window       time.Duration
	MaxBatchSize int
	Limiter      *PriorityRateLimiter
	Label        string
	KeyOf        func(T) string
	FetchBatch   func(context.Context, []string) ([]T, error)
}

type BatchResult[T any] struct {
	Items     map[string]T
	Coalesced bool
}

type pendingBatchRequest[T any] struct {
	ctx      context.Context
	symbols  []string
	priority Priority
	done     chan batchResultOrErr[T]
}

type batchResultOrErr[T any] struct {
	result BatchResult[T]
	err    error
}

// SymbolBatcher collects concurrent per-symbol requests arriving within a short window,
// merges and deduplicates symbols, chunks them into <=500 slices, and dispatches via
// PriorityRateLimiter.
type SymbolBatcher[T any] struct {
	window       time.Duration
	maxBatchSize int
	limiter      *PriorityRateLimiter
	label        string
	keyOf        func(T) string
	fetchBatch   func(context.Context, []string) ([]T, error)

	mu      sync.Mutex
	pending []*pendingBatchRequest[T]
	timer   *time.Timer
	closed  bool
}

func NewSymbolBatcher[T any](opts SymbolBatcherOptions[T]) *SymbolBatcher[T] {
	win := opts.Window
	if win <= 0 {
		win = 40 * time.Millisecond
	}
	maxBatch := opts.MaxBatchSize
	if maxBatch <= 0 {
		maxBatch = 500
	}
	return &SymbolBatcher[T]{
		window:       win,
		maxBatchSize: maxBatch,
		limiter:      opts.Limiter,
		label:        opts.Label,
		keyOf:        opts.KeyOf,
		fetchBatch:   opts.FetchBatch,
	}
}

func (b *SymbolBatcher[T]) Request(ctx context.Context, symbols []string, priority Priority) (BatchResult[T], error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return BatchResult[T]{}, err
	}
	if priority != PriorityLow {
		priority = PriorityHigh
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return BatchResult[T]{}, errors.New("SymbolBatcher closed")
	}

	req := &pendingBatchRequest[T]{
		ctx:      ctx,
		symbols:  slices.Clone(symbols),
		priority: priority,
		done:     make(chan batchResultOrErr[T], 1),
	}
	b.pending = append(b.pending, req)
	if b.timer == nil {
		b.timer = time.AfterFunc(b.window, b.flush)
	}
	b.mu.Unlock()

	select {
	case out := <-req.done:
		return out.result, out.err
	case <-ctx.Done():
		return BatchResult[T]{}, ctx.Err()
	}
}

func (b *SymbolBatcher[T]) Close() {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.closed = true
	if b.timer != nil {
		b.timer.Stop()
		b.timer = nil
	}
	waiters := b.pending
	b.pending = nil
	b.mu.Unlock()

	err := errors.New("SymbolBatcher closed")
	for _, w := range waiters {
		w.done <- batchResultOrErr[T]{err: err}
	}
}

func (b *SymbolBatcher[T]) flush() {
	b.mu.Lock()
	b.timer = nil
	if b.closed || len(b.pending) == 0 {
		b.mu.Unlock()
		return
	}
	waiters := b.pending
	b.pending = nil
	b.mu.Unlock()

	mergedSymbols := make([]string, 0, len(waiters)*2)
	batchPriority := PriorityLow
	activeCount := 0
	for _, w := range waiters {
		if w.ctx.Err() != nil {
			continue
		}
		activeCount++
		if w.priority == PriorityHigh {
			batchPriority = PriorityHigh
		}
		for _, sym := range w.symbols {
			if !slices.Contains(mergedSymbols, sym) {
				mergedSymbols = append(mergedSymbols, sym)
			}
		}
	}

	if activeCount == 0 || len(mergedSymbols) == 0 {
		for _, w := range waiters {
			if err := w.ctx.Err(); err != nil {
				w.done <- batchResultOrErr[T]{err: err}
			} else {
				w.done <- batchResultOrErr[T]{result: BatchResult[T]{Items: map[string]T{}}}
			}
		}
		return
	}

	coalesced := activeCount > 1
	mergedResult := make(map[string]T, len(mergedSymbols))

	var fetchErr error
	for start := 0; start < len(mergedSymbols); start += b.maxBatchSize {
		end := min(start+b.maxBatchSize, len(mergedSymbols))
		chunk := mergedSymbols[start:end]
		rows, err := ScheduleTyped(b.limiter, context.Background(), batchPriority, b.label, func(c context.Context) ([]T, error) {
			return b.fetchBatch(c, chunk)
		})
		if err != nil {
			fetchErr = err
			break
		}
		for _, row := range rows {
			mergedResult[b.keyOf(row)] = row
		}
	}

	if fetchErr != nil {
		for _, w := range waiters {
			w.done <- batchResultOrErr[T]{err: fetchErr}
		}
		return
	}

	for _, w := range waiters {
		subset := make(map[string]T, len(w.symbols))
		for _, sym := range w.symbols {
			if item, ok := mergedResult[sym]; ok {
				subset[sym] = item
			}
		}
		w.done <- batchResultOrErr[T]{
			result: BatchResult[T]{
				Items:     subset,
				Coalesced: coalesced,
			},
		}
	}
}
