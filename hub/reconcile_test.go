package hub

import (
	"context"
	"errors"
	"sort"
	"sync"
	"testing"
	"time"
)

// setFake models an upstream with a real subscription set and injectable failures.
type setFake struct {
	mu       sync.Mutex
	subs     map[string]bool
	failSub  int // fail the next N Subscribe calls (ambiguous: state still changes)
	failUnsb bool
}

func newSetFake() *setFake { return &setFake{subs: map[string]bool{}} }

func (f *setFake) Quotes(context.Context, []string) ([]Quote, error) { return nil, nil }
func (f *setFake) History(context.Context, Query) (Series, error)    { return Series{}, nil }
func (f *setFake) Close() error                                      { return nil }
func (f *setFake) Subscribe(_ context.Context, s string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.subs[s] = true
	if f.failSub > 0 {
		f.failSub--
		return errors.New("ambiguous")
	}
	return nil
}
func (f *setFake) Unsubscribe(_ context.Context, s string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failUnsb {
		return errors.New("ambiguous")
	}
	delete(f.subs, s)
	return nil
}
func (f *setFake) set() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for s := range f.subs {
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

func TestReconcileNoopWhenHealthy(t *testing.T) {
	h := New(newSetFake(), 10, 4)
	defer h.Close()
	if e := h.Reconcile(context.Background()); e != nil || h.Status()["epoch"].(uint64) != 0 {
		t.Fatalf("%v %v", e, h.Status())
	}
}

func TestReconcileRecoversFailedSubscribeAndDropsOrphan(t *testing.T) {
	f := newSetFake()
	h := New(f, 10, 4)
	defer h.Close()
	ctx := context.Background()
	// Healthy client keeps AAPL desired.
	_, stopA, e := h.Subscribe(ctx, "AAPL.US")
	if e != nil {
		t.Fatal(e)
	}
	defer stopA()
	// Ambiguous failure on 700.HK: upstream may have subscribed, nobody wants it.
	f.failSub = 1
	if _, _, e = h.Subscribe(ctx, "700.HK"); e == nil {
		t.Fatal("wanted failure")
	}
	if h.Status()["status"] != "reconcile_required" {
		t.Fatal(h.Status())
	}
	if e = h.Reconcile(ctx); e != nil {
		t.Fatal(e)
	}
	got := f.set()
	if len(got) != 1 || got[0] != "AAPL.US" {
		t.Fatalf("upstream set %v, want only AAPL.US", got)
	}
	st := h.Status()
	if st["status"] != "ok" || st["epoch"].(uint64) != 1 || st["upstream_symbols"] != 1 {
		t.Fatalf("%v", st)
	}
	if _, stop, e := h.Subscribe(ctx, "700.HK"); e != nil {
		t.Fatalf("subscribe after recovery: %v", e)
	} else {
		stop()
	}
}

func TestReconcileFailureKeepsStateAndIsRetryable(t *testing.T) {
	f := newSetFake()
	h := New(f, 10, 4)
	defer h.Close()
	ctx := context.Background()
	_, stop, _ := h.Subscribe(ctx, "AAPL.US")
	f.failUnsb = true
	stop() // unsubscribe fails -> uncertain, orphan upstream
	if h.Status()["status"] != "reconcile_required" {
		t.Fatal(h.Status())
	}
	if e := h.Reconcile(ctx); e == nil {
		t.Fatal("wanted failure")
	}
	if st := h.Status(); st["status"] != "reconcile_required" || st["epoch"].(uint64) != 0 {
		t.Fatalf("%v", st)
	}
	f.failUnsb = false
	if e := h.Reconcile(ctx); e != nil || len(f.set()) != 0 {
		t.Fatalf("retry: %v %v", e, f.set())
	}
	if h.Status()["epoch"].(uint64) != 1 {
		t.Fatal(h.Status())
	}
}

func TestReconcileAfterCloseFails(t *testing.T) {
	h := New(newSetFake(), 10, 4)
	h.Close()
	if e := h.Reconcile(context.Background()); !errors.Is(e, ErrClosed) {
		t.Fatal(e)
	}
}

func TestSuperviseRecoversThenStops(t *testing.T) {
	f := newSetFake()
	h := New(f, 10, 4)
	ctx, cancel := context.WithCancel(context.Background())
	f.failSub = 1
	if _, _, e := h.Subscribe(ctx, "AAPL.US"); e == nil {
		t.Fatal("wanted failure")
	}
	done := make(chan struct{})
	go func() { h.Supervise(ctx, time.Millisecond, 5*time.Millisecond); close(done) }()
	deadline := time.After(2 * time.Second)
	for h.Status()["status"] != "ok" {
		select {
		case <-deadline:
			t.Fatalf("not recovered: %v", h.Status())
		case <-time.After(time.Millisecond):
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Supervise did not stop")
	}
	h.Close()
}
