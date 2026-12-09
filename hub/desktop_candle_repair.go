package hub

import (
	"sort"
	"time"
)

const (
	maxCandleRepairs = 128
	maxCandleGap     = 15
	candleRepairWait = 65 * time.Second
	candleRetryWait  = 10 * time.Second
	candleMaxRetries = 6
)

type candleRepair struct {
	next     time.Time
	attempts int
	missing  bool
}

func hasCurrentRegularTrade(batch TradeBatch) bool {
	start := time.UnixMilli(batch.ReceivedAt).Truncate(time.Minute).UnixMilli()
	for _, t := range batch.Trades {
		if t.Session == "regular" && t.EventAt >= start {
			return true
		}
	}
	return false
}

func (s *desktopCandleState) scheduleRepair(open int64) {
	if s.repaired[open] {
		return
	}
	if p, ok := s.pending[open]; !ok {
		s.pending[open] = candleRepair{next: s.repairAt(open)}
	} else if p.missing {
		// The previously absent label now has a real trade. Missing a
		// provider row after the retry budget is no longer acceptable.
		p.missing = false
		p.attempts = 0
		s.pending[open] = p
	}
}

// observeMinute schedules only missing labels between observed regular
// minutes on the same local trading day. A longer interruption requires
// a new complete display snapshot, not an unbounded repair request.
func (s *desktopCandleState) observeMinute(open int64) error {
	if s.lastMinute == 0 {
		s.lastMinute = open
		return nil
	}
	if open <= s.lastMinute {
		return nil
	}
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		return err
	}
	previous := s.lastMinute
	s.lastMinute = open
	if time.UnixMilli(previous).In(loc).Format("2006-01-02") != time.UnixMilli(open).In(loc).Format("2006-01-02") {
		return nil
	}
	previousSession, previousOK := s.labelSession(previous)
	currentSession, currentOK := s.labelSession(open)
	if !previousOK || !currentOK || previousSession != currentSession {
		return nil
	}
	step := desktopCandlePeriod(s.q.Period).Milliseconds()
	missing := (open-previous)/step - 1
	if missing > maxCandleGap {
		return ErrTradeInterrupted
	}
	for at := previous + step; at < open; at += step {
		if session, ok := s.labelSession(at); !ok || session != currentSession {
			continue
		}
		if _, exists := s.pending[at]; !exists && !s.repaired[at] {
			s.pending[at] = candleRepair{next: s.repairAt(at), missing: true}
		}
	}
	if len(s.pending) > maxCandleRepairs {
		return ErrTradeInterrupted
	}
	return nil
}

func (s *desktopCandleState) dueRepairs(now time.Time) []int64 {
	due := make([]int64, 0, len(s.pending))
	for open, p := range s.pending {
		if !now.Before(p.next) {
			due = append(due, open)
		}
	}
	sort.Slice(due, func(i, j int) bool { return due[i] < due[j] })
	return due
}

// repair replaces only exact requested labels from provider history. The
// provider row is not a durable confirmation or coverage certificate.
// Missing labels and RPC failures have bounded retries; no invented bars.
func (s *desktopCandleState) repair(due []int64, series Series, pullErr error, now time.Time) ([]DesktopCandleEvent, error) {
	if pullErr == nil && (series.Symbol != s.q.Symbol || series.Period != s.q.Period || series.Session != s.q.Session ||
		series.Adjustment != s.q.Adjustment || series.Source != "longbridge") {
		return nil, ErrInvalid
	}
	rows := make(map[int64]Bar, len(series.Bars))
	if pullErr == nil {
		for _, b := range series.Bars {
			rows[b.OpenAt] = b
		}
	}
	out := make([]DesktopCandleEvent, 0, len(due))
	for _, open := range due {
		p, ok := s.pending[open]
		if !ok {
			continue
		}
		if b, found := rows[open]; found && !now.Before(s.repairAt(open)) {
			o, e1 := displayPrice(b.Open)
			h, e2 := displayPrice(b.High)
			l, e3 := displayPrice(b.Low)
			c, e4 := displayPrice(b.Close)
			if e1 != nil || e2 != nil || e3 != nil || e4 != nil || h < o || h < c || l > o || l > c || b.Volume < 0 {
				return nil, ErrInvalid
			}
			b.Confirmed = nil
			out = append(out, DesktopCandleEvent{Kind: "bar", Bar: &b, Source: "longbridge", Quality: "provider_corrected", LocalClosed: true})
			delete(s.pending, open)
			s.repaired[open] = true
			if len(s.repaired) > maxCandleRepairs {
				return nil, ErrTradeInterrupted
			}
			continue
		}
		p.attempts++
		if p.attempts >= candleMaxRetries {
			if p.missing && pullErr == nil {
				// Absence may mean no trade, not confirmed loss. Explicitly
				// report an unverified label and never fabricate OHLCV.
				out = append(out, DesktopCandleEvent{Kind: "gap", Source: "longbridge", Quality: "unverified_gap", GapFromMS: open, GapToMS: s.bucketClose(open).UnixMilli()})
				delete(s.pending, open)
				continue
			}
			return nil, ErrTradeInterrupted
		}
		p.next = now.Add(candleRetryWait)
		s.pending[open] = p
	}
	return out, nil
}
