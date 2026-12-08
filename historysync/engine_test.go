package historysync

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

var dataset = storage.Dataset{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Source: "fixture", Scope: "local", Basis: "v1"}

type memoryRepo struct {
	ranges []storage.CoverageRange
	writes int
	fail   error
}

func (r *memoryRepo) Coverage(ctx context.Context, _ storage.Dataset, _ storage.Interval) ([]storage.CoverageRange, error) {
	return append([]storage.CoverageRange(nil), r.ranges...), ctx.Err()
}
func (r *memoryRepo) PutHistory(ctx context.Context, _ storage.Dataset, _ []storage.Observation, c storage.CoverageRange) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if r.fail != nil {
		return 0, r.fail
	}
	r.writes++
	r.ranges = append(r.ranges, c)
	return int64(r.writes), nil
}

type fetchFunc func(context.Context, storage.Dataset, storage.Interval, int) (Page, error)

func (f fetchFunc) FetchPage(c context.Context, d storage.Dataset, i storage.Interval, limit int) (Page, error) {
	return f(c, d, i, limit)
}

func interval(a, b int64) storage.Interval { return storage.Interval{Start: a, End: b} }
func page(d storage.Dataset, r storage.Interval, status storage.CoverageStatus) Page {
	return Page{Dataset: d, Coverage: storage.CoverageRange{Interval: r, Status: status, Evidence: "synthetic explicit evidence"}}
}
func bar(at int64) storage.Observation {
	return storage.Observation{Bar: hub.Bar{OpenAt: at, Open: "10", High: "11", Low: "9", Close: "10", Volume: 1}, ReceivedAt: 1000}
}
func newEngine(t *testing.T, r Repository, s Source, maxPages, maxPending int) *Engine {
	t.Helper()
	e, err := New(r, s, Config{PageSize: 2, MaxPages: maxPages, MaxPending: maxPending})
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestFillOnlyMissingAndResume(t *testing.T) {
	ctx := context.Background()
	r := &memoryRepo{ranges: []storage.CoverageRange{page(dataset, interval(20, 30), storage.CoverageVerified).Coverage}}
	var calls []storage.Interval
	s := fetchFunc(func(_ context.Context, d storage.Dataset, i storage.Interval, limit int) (Page, error) {
		if limit != 2 {
			t.Fatal("limit", limit)
		}
		calls = append(calls, i)
		return page(d, interval(i.Start, min(i.Start+10, i.End)), storage.CoverageVerified), nil
	})
	e := newEngine(t, r, s, 2, 4)
	first, err := e.Fill(ctx, dataset, interval(10, 50))
	if !errors.Is(err, ErrPageBudget) || first.Complete || first.Pages != 2 || !reflect.DeepEqual(first.Missing, []storage.Interval{interval(40, 50)}) {
		t.Fatalf("first %+v %v", first, err)
	}
	second, err := e.Fill(ctx, dataset, interval(10, 50))
	if err != nil || !second.Complete || second.Pages != 1 {
		t.Fatalf("second %+v %v", second, err)
	}
	cached, err := e.Fill(ctx, dataset, interval(10, 50))
	if err != nil || !cached.Complete || cached.Pages != 0 || !reflect.DeepEqual(calls, []storage.Interval{interval(10, 20), interval(30, 50), interval(40, 50)}) {
		t.Fatalf("cached %+v %v calls %v", cached, err, calls)
	}
}

func TestUnknownIsNotComplete(t *testing.T) {
	r := &memoryRepo{}
	e := newEngine(t, r, fetchFunc(func(_ context.Context, d storage.Dataset, i storage.Interval, _ int) (Page, error) {
		return page(d, i, storage.CoverageUnknown), nil
	}), 4, 2)
	got, err := e.Fill(context.Background(), dataset, interval(10, 20))
	if err != nil || got.Complete || got.Pages != 1 || !reflect.DeepEqual(got.Missing, []storage.Interval{interval(10, 20)}) {
		t.Fatalf("got %+v %v", got, err)
	}
}

func TestRejectInvalidPagesBeforeWrite(t *testing.T) {
	for name, change := range map[string]func(*Page){
		"wrong source":     func(p *Page) { p.Dataset.Source = "other" },
		"wrong scope":      func(p *Page) { p.Dataset.Scope = "other" },
		"no progress":      func(p *Page) { p.Coverage.End = p.Coverage.Start },
		"skip prefix":      func(p *Page) { p.Coverage.Start++ },
		"outside range":    func(p *Page) { p.Coverage.End++ },
		"no evidence":      func(p *Page) { p.Coverage.Evidence = "" },
		"out of range bar": func(p *Page) { p.Bars = []storage.Observation{bar(20)} },
		"duplicate bar":    func(p *Page) { p.Bars = []storage.Observation{bar(10), bar(10)} },
		"unsorted":         func(p *Page) { p.Bars = []storage.Observation{bar(11), bar(10)} },
		"too many":         func(p *Page) { p.Bars = []storage.Observation{bar(10), bar(11), bar(12)} },
		"invalid price":    func(p *Page) { b := bar(10); b.Bar.High = "1"; p.Bars = []storage.Observation{b} },
	} {
		t.Run(name, func(t *testing.T) {
			r := &memoryRepo{}
			e := newEngine(t, r, fetchFunc(func(_ context.Context, d storage.Dataset, i storage.Interval, _ int) (Page, error) {
				p := page(d, i, storage.CoverageVerified)
				change(&p)
				return p, nil
			}), 4, 2)
			got, err := e.Fill(context.Background(), dataset, interval(10, 20))
			if !errors.Is(err, ErrInvalidPage) || got.Complete || r.writes != 0 {
				t.Fatalf("got %+v %v writes=%d", got, err, r.writes)
			}
		})
	}
}

func TestFailuresPreserveEarlierPages(t *testing.T) {
	for _, storeFailure := range []bool{false, true} {
		r := &memoryRepo{}
		boom := errors.New("injected failure")
		e := newEngine(t, r, fetchFunc(func(_ context.Context, d storage.Dataset, i storage.Interval, _ int) (Page, error) {
			if i.Start == 20 {
				if !storeFailure {
					return Page{}, boom
				}
				r.fail = boom
			}
			return page(d, interval(i.Start, i.Start+10), storage.CoverageVerified), nil
		}), 4, 2)
		got, err := e.Fill(context.Background(), dataset, interval(10, 30))
		if !errors.Is(err, boom) || got.Complete || got.Pages != 1 || r.writes != 1 {
			t.Fatalf("got %+v %v writes=%d", got, err, r.writes)
		}
		missing, err := e.Plan(context.Background(), dataset, interval(10, 30))
		if err != nil || !reflect.DeepEqual(missing, []storage.Interval{interval(20, 30)}) {
			t.Fatalf("missing %v %v", missing, err)
		}
	}
}

func TestConcurrentFillReplansAndBoundsAdmission(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r := &memoryRepo{}
	started, release := make(chan struct{}), make(chan struct{})
	calls := 0
	e := newEngine(t, r, fetchFunc(func(c context.Context, d storage.Dataset, i storage.Interval, _ int) (Page, error) {
		calls++
		if calls == 1 {
			close(started)
			select {
			case <-release:
			case <-c.Done():
				return Page{}, c.Err()
			}
		}
		return page(d, i, storage.CoverageVerified), nil
	}), 4, 2)
	first, second := make(chan error, 1), make(chan error, 1)
	go func() { _, err := e.Fill(ctx, dataset, interval(10, 20)); first <- err }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	go func() {
		got, err := e.Fill(ctx, dataset, interval(10, 20))
		if err == nil && (!got.Complete || got.Pages != 0) {
			err = errors.New("waiting request did not use cache")
		}
		second <- err
	}()
	for len(e.admission) != 2 {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	if _, err := e.Fill(ctx, dataset, interval(10, 20)); !errors.Is(err, ErrBusy) {
		t.Fatalf("expected busy, got %v", err)
	}
	close(release)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if err := <-second; err != nil {
		t.Fatal(err)
	}
	if calls != 1 || r.writes != 1 {
		t.Fatalf("calls %d writes %d", calls, r.writes)
	}
}

func TestCancellationBeforeCommit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := &memoryRepo{}
	e := newEngine(t, r, fetchFunc(func(_ context.Context, d storage.Dataset, i storage.Interval, _ int) (Page, error) {
		cancel()
		return page(d, i, storage.CoverageVerified), nil
	}), 4, 2)
	got, err := e.Fill(ctx, dataset, interval(10, 20))
	if !errors.Is(err, context.Canceled) || got.Complete || r.writes != 0 {
		t.Fatalf("got %+v %v writes %d", got, err, r.writes)
	}
}

func TestCancellationWhileQueued(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r := &memoryRepo{}
	started, release := make(chan struct{}), make(chan struct{})
	e := newEngine(t, r, fetchFunc(func(c context.Context, d storage.Dataset, i storage.Interval, _ int) (Page, error) {
		close(started)
		select {
		case <-release:
		case <-c.Done():
			return Page{}, c.Err()
		}
		return page(d, i, storage.CoverageVerified), nil
	}), 4, 2)
	first := make(chan error, 1)
	go func() { _, err := e.Fill(ctx, dataset, interval(10, 20)); first <- err }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	waiting, stop := context.WithCancel(ctx)
	defer stop()
	second := make(chan error, 1)
	go func() { _, err := e.Fill(waiting, dataset, interval(10, 20)); second <- err }()
	for len(e.admission) != 2 {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	stop()
	if err := <-second; !errors.Is(err, context.Canceled) {
		t.Fatalf("queued cancel: %v", err)
	}
	close(release)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if len(e.admission) != 0 || len(e.lane) != 0 || r.writes != 1 {
		t.Fatal("admission leak or unexpected write")
	}
}
