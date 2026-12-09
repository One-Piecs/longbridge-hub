package hub

import (
	"context"
	"strings"
	"time"
)

// DesktopHistoryProvider is optional. It returns live upstream candles
// for display, not a durable cache, factor record or coverage assertion.
type DesktopHistoryProvider interface {
	DesktopHistory(context.Context, Query, int64) (Series, error)
}

func (s *QuoteService) DesktopHistory(ctx context.Context, q Query, endMS int64) (Series, error) {
	q, err := validateDesktopQuery(q)
	if err != nil || endMS < 0 || endMS > time.Now().UnixMilli() ||
		(q.Session == "all" && !strings.HasSuffix(q.Symbol, ".US")) {
		return Series{}, ErrInvalid
	}
	p, ok := s.hub.p.(DesktopHistoryProvider)
	if !ok {
		return Series{}, ErrUnsupported
	}
	call, finish, err := s.admit(ctx)
	if err != nil {
		return Series{}, err
	}
	defer finish()
	key := desktopHistoryKey{query: q, endMS: endMS}
	flight, leader, err := s.displayFlights.join(key)
	if err != nil {
		return Series{}, err
	}
	if !leader {
		return flight.wait(call)
	}
	out, err := s.pullDesktopHistory(call, p, q, endMS)
	s.displayFlights.complete(key, flight, out, err)
	return cloneDesktopSeries(out), err
}

func (s *QuoteService) pullDesktopHistory(call context.Context, p DesktopHistoryProvider, q Query, endMS int64) (Series, error) {
	gate := s.candles
	if endMS != 0 {
		gate = s.pages
	}
	if !gate.take(false) {
		return Series{}, ErrCapacity
	}
	defer gate.release(false)
	request, cancel := context.WithTimeout(call, 15*time.Second)
	defer cancel()
	out, err := p.DesktopHistory(request, q, endMS)
	if err != nil {
		return Series{}, err
	}
	if out.Symbol != q.Symbol || out.Period != q.Period || out.Session != q.Session || out.Adjustment != q.Adjustment || out.Source != "longbridge" || len(out.Bars) > q.Count {
		return Series{}, ErrInvalid
	}
	var prev int64
	for _, b := range out.Bars {
		if b.OpenAt <= prev || (endMS != 0 && b.OpenAt > endMS) || b.OpenAt > time.Now().UnixMilli() {
			return Series{}, ErrInvalid
		}
		prev = b.OpenAt
	}
	return out, request.Err()
}

// validateDesktopQuery extends only the volatile desktop contract. Research
// history, persistence and public HTTP query validation keep their original
// period constraints until their own coverage contracts are extended.
func validateDesktopQuery(q Query) (Query, error) {
	period := q.Period
	if desktopCandlePeriod(period) > 0 && period != "" {
		q.Period = "1m"
	}
	q, err := Validate(q)
	q.Period = period
	return q, err
}
