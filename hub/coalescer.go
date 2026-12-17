package hub

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

type singleflightCall[T any] struct {
	done     chan struct{}
	cancel   context.CancelFunc
	waiters  int
	val      T
	err      error
	priority *sharedPriority
}

type sharedPriorityKey struct{}

type sharedPriority struct {
	// Only opt-in cross-key joins consult this flag. Exact-key sharing is
	// unchanged. Seal immediately before the supplier callback starts.
	crossJoinSealed atomic.Bool
	mu        sync.Mutex
	high      bool
	next      uint64
	promoters map[uint64]func()
}

func (p *sharedPriority) isHigh() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.high
}

func (p *sharedPriority) promote() {
	p.mu.Lock()
	if p.high {
		p.mu.Unlock()
		return
	}
	p.high = true
	callbacks := make([]func(), 0, len(p.promoters))
	for _, callback := range p.promoters {
		callbacks = append(callbacks, callback)
	}
	p.mu.Unlock()
	for _, callback := range callbacks {
		callback()
	}
}

func (p *sharedPriority) register(callback func()) func() {
	p.mu.Lock()
	p.next++
	id := p.next
	if p.promoters == nil {
		p.promoters = make(map[uint64]func())
	}
	p.promoters[id] = callback
	high := p.high
	p.mu.Unlock()
	if high {
		callback()
	}
	return func() {
		p.mu.Lock()
		delete(p.promoters, id)
		p.mu.Unlock()
	}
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
	return s.DoPriority(ctx, key, PriorityHigh, fn)
}

func (s *Singleflight[T]) DoPriority(ctx context.Context, key string, priority Priority, fn func(context.Context) (T, error)) (T, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		var zero T
		return zero, false, err
	}
	s.mu.Lock()
	call, coalesced := s.inflight[key]
	if !coalesced {
		sharedCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		call = &singleflightCall[T]{done: make(chan struct{}), cancel: cancel, priority: &sharedPriority{high: priority != PriorityLow}}
		sharedCtx = context.WithValue(sharedCtx, sharedPriorityKey{}, call.priority)
		s.inflight[key] = call
		go s.run(key, call, sharedCtx, fn)
	}
	call.waiters++
	s.mu.Unlock()
	return s.wait(ctx,key,priority,call,coalesced)
}

// tryJoinQueued only attaches to an existing, not-yet-sealed candidate.
// Exact-key work takes precedence. No extra wait window or task is created.
// Check and attach under the same registry lock used for cancellation;
// the atomic seal load linearizes admission before supplier dispatch.
func(s *Singleflight[T]) tryJoinQueued(ctx context.Context,exact string,candidates []string,priority Priority)(T,int,error){
 val,index,err,_:=s.tryJoinQueuedObserved(ctx,exact,candidates,priority)
 return val,index,err
}

// The observation is made under the existing registry lock. A sealed
// candidate means the cross-count admission cut has passed, not that
// the supplier necessarily finished. Never expose keys or add a wait.
func(s *Singleflight[T]) tryJoinQueuedObserved(ctx context.Context,exact string,candidates []string,priority Priority)(T,int,error,freshWiderDecision){
 var zero T
 if err:=ctx.Err();err!=nil{return zero,-1,err,widerCanceled}
 s.mu.Lock()
 if s.inflight[exact]!=nil{s.mu.Unlock();return zero,-1,nil,widerExactPending}
 reason:=widerNoCandidate
 for i,key:=range candidates{
  call:=s.inflight[key]
  if call==nil{continue}
  if call.priority.crossJoinSealed.Load(){reason=widerSealed;continue}
  call.waiters++
  s.mu.Unlock()
  val,_,err:=s.wait(ctx,key,priority,call,true)
  return val,i,err,widerAttached
 }
 s.mu.Unlock()
 return zero,-1,nil,reason
}

func sealCrossJoin(ctx context.Context){
	if p,ok:=ctx.Value(sharedPriorityKey{}).(*sharedPriority);ok{p.crossJoinSealed.Store(true)}
}

func(s *Singleflight[T]) wait(ctx context.Context,key string,priority Priority,call *singleflightCall[T],coalesced bool)(T,bool,error){
	if coalesced && priority != PriorityLow {
		call.priority.promote()
	}

	select {
	case <-call.done:
		return call.val, coalesced, call.err
	case <-ctx.Done():
		s.mu.Lock()
		call.waiters--
		if call.waiters == 0 && s.inflight[key] == call {
			delete(s.inflight, key)
			call.cancel()
		}
		s.mu.Unlock()
		var zero T
		return zero, coalesced, ctx.Err()
	}
}

func (s *Singleflight[T]) run(key string, call *singleflightCall[T], ctx context.Context, fn func(context.Context) (T, error)) {
	defer func() {
		if recovered := recover(); recovered != nil {
			call.err = errors.New("singleflight task panicked")
		}
		call.cancel()
		s.mu.Lock()
		if s.inflight[key] == call {
			delete(s.inflight, key)
		}
		close(call.done)
		s.mu.Unlock()
	}()
	call.val, call.err = fn(ctx)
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
	ctx context.Context
	cancel context.CancelFunc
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
	ctx,cancel:=context.WithCancel(context.Background())
	return &SymbolBatcher[T]{
		ctx:ctx,cancel:cancel,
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

	if len(b.pending)>=1024{b.mu.Unlock();return BatchResult[T]{},NewHubError(429,"HUB_QUEUE_FULL","Batch request queue full")}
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
		b.mu.Lock()
		b.pending=slices.DeleteFunc(b.pending,func(p *pendingBatchRequest[T])bool{return p==req})
		b.mu.Unlock()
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
	b.cancel()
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
	var active []*pendingBatchRequest[T]
	for _, w := range waiters {
		if w.ctx.Err() != nil {
			continue
		}
		activeCount++
		active=append(active,w)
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

	// A flushed batch is bounded by Hub lifetime and by its remaining
	// callers, not context.Background. Cancel queued work when all leave.
	ctx,cancel:=context.WithTimeout(b.ctx,30*time.Second)
	defer cancel()
	var remaining atomic.Int32
	remaining.Store(int32(len(active)))
	var stops []func()bool
	for _,w:=range active{
		stops=append(stops,context.AfterFunc(w.ctx,func(){if remaining.Add(-1)==0{cancel()}}))
	}
	defer func(){for _,stop:=range stops{stop()}}()
	coalesced := activeCount > 1
	mergedResult := make(map[string]T, len(mergedSymbols))

	var fetchErr error
	for start := 0; start < len(mergedSymbols); start += b.maxBatchSize {
		end := min(start+b.maxBatchSize, len(mergedSymbols))
		chunk := mergedSymbols[start:end]
		rows, err := ScheduleTyped(b.limiter, ctx, batchPriority, b.label, func(c context.Context) ([]T, error) {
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
