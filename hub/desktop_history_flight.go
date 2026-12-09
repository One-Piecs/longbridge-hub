package hub

import (
	"context"
	"sync"
)

const maxDesktopHistoryFlights = 64

type desktopHistoryKey struct {
	query Query
	endMS int64
}

type desktopHistoryFlight struct {
	done chan struct{}
	out  Series
	err  error
}

// Coalesce only simultaneous, identical display requests within one
// authorized Engine session. No completed result is cached. A canceled
// leader ends its shared RPC; waiters may independently cancel or retry.
type desktopHistoryFlights struct {
	mu     sync.Mutex
	active map[desktopHistoryKey]*desktopHistoryFlight
}

func (g *desktopHistoryFlights) join(key desktopHistoryKey) (*desktopHistoryFlight, bool, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if f := g.active[key]; f != nil {
		return f, false, nil
	}
	if len(g.active) >= maxDesktopHistoryFlights {
		return nil, false, ErrCapacity
	}
	if g.active == nil {
		g.active = make(map[desktopHistoryKey]*desktopHistoryFlight)
	}
	f := &desktopHistoryFlight{done: make(chan struct{})}
	g.active[key] = f
	return f, true, nil
}

func (g *desktopHistoryFlights) complete(key desktopHistoryKey, f *desktopHistoryFlight, out Series, err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	f.out, f.err = cloneDesktopSeries(out), err
	delete(g.active, key)
	close(f.done)
}

func (f *desktopHistoryFlight) wait(ctx context.Context) (Series, error) {
	select {
	case <-ctx.Done():
		return Series{}, ctx.Err()
	case <-f.done:
		if err := ctx.Err(); err != nil {
			return Series{}, err
		}
		return cloneDesktopSeries(f.out), f.err
	}
}

func cloneDesktopSeries(s Series) Series {
	if s.Bars == nil {
		return s
	}
	rows := make([]Bar, len(s.Bars))
	copy(rows, s.Bars)
	for i := range rows {
		if rows[i].CloseAt != nil {
			v := *rows[i].CloseAt
			rows[i].CloseAt = &v
		}
		if rows[i].Confirmed != nil {
			v := *rows[i].Confirmed
			rows[i].Confirmed = &v
		}
	}
	s.Bars = rows
	return s
}
