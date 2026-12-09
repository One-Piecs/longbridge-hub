package hub

import (
	"context"
	"math"
	"slices"
	"time"
)

const (
	candleAuditPage = 20
	candleAuditTick = 5 * time.Second
	candleAuditActiveInterval = time.Minute
	candleAuditIdleInterval = 5 * time.Minute
)

// Audit is deliberately separate from the trade synthesizer. A REST row can
// detect an incomplete live ring, but cannot rebase the synthesizer's trade
// fingerprints or establish a tick-level cut. Never splice it into that ring.
func (h *SubscriptionHub) runCandleAudit() {
	t := time.NewTicker(candleAuditTick)
	defer t.Stop()
	for {
		select {
		case <-h.ctx.Done():
			return
		case <-t.C:
			h.auditOneCandleSeries()
		}
	}
}

func (h *SubscriptionHub) auditOneCandleSeries() {
	h.mu.Lock()
	now := h.now()
	if h.closed {
		h.mu.Unlock()
		return
	}
	var key string
	var target *candleSubEntry
	for k, sub := range h.candleSubs {
		if sub.refCount <= 0 || sub.bootstrap != nil || sub.session != SessionAll ||
			MustDetectMarket(sub.symbol) != MarketUS || !isMinutePeriod(sub.period) {
			continue
		}
		live := h.liveCandles[k]
		if live == nil || live.uncertain {
			continue
		}
		delay := candleAuditIdleInterval
		if !sub.lastActivity.IsZero() && now.Sub(sub.lastActivity) < 2*candleAuditIdleInterval {
			delay = candleAuditActiveInterval
		}
		if !sub.lastAudit.IsZero() && now.Sub(sub.lastAudit) < delay {
			continue
		}
		if target == nil || sub.lastAudit.Before(target.lastAudit) ||
			(sub.lastAudit.Equal(target.lastAudit) && k < key) {
			key, target = k, sub
		}
	}
	if target == nil {
		h.mu.Unlock()
		return
	}
	target.lastAudit = now
	epoch := h.upstreamEpoch
	symbol, period, session := target.symbol, target.period, target.session
	h.candleAuditAttempts++
	h.mu.Unlock()

	ctx, cancel := context.WithTimeout(h.ctx, 10*time.Second)
	defer cancel()
	rows, err := ScheduleTyped(h.limiter, ctx, PriorityLow, "ws.audit_candles", func(c context.Context) ([]NormalizedCandlestick,error) {
		return h.upstream.Candlesticks(c,symbol,period,candleAuditPage,AdjustNone,session)
	})
	h.mu.Lock()
	if h.closed || h.upstreamEpoch != epoch || h.candleSubs[key] != target ||
		target.refCount <= 0 || target.bootstrap != nil || target.session != session {
		h.mu.Unlock()
		return
	}
	if err != nil {
		h.candleAuditFailures++
		h.mu.Unlock()
		return
	}
	live := h.liveCandles[key]
	if live == nil || live.uncertain {
		h.mu.Unlock()
		return
	}
	// Only compare buckets that had already closed well before the request.
	// Compare with the current live ring after the response, not an old copy.
	// A concurrent late revision can produce a conservative extra hint, never
	// overwrite a push. Absence of rows is not proof that the cache is clean.
	first,last,compared := closedCandleDifference(live.bars,rows,period,now)
	if compared == 0 {
		h.candleAuditFailures++
		h.mu.Unlock()
		return
	}
	if first == 0 {
		// A rolling window cannot prove an older detected gap was repaired.
		h.mu.Unlock()
		return
	}
	target.auditMismatch = true
	h.candleAuditMismatches++
	targets := h.matchingClientsLocked(func(c *ClientSession) bool {
		requested,ok := c.candleKeys[key]
		if !c.Reliable || !ok || c.candlePending[key] != nil { return false }
		// Only alert a view when at least one differing row belongs to it.
		if requested == SessionAll { return true }
		f,_,_ := closedCandleDifference(projectAuditRows(live.bars,requested),projectAuditRows(rows,requested),period,now)
		return f != 0
	})
	h.mu.Unlock()
	h.broadcastTargetsClass(targets,map[string]any{
		"type":"candle_reconcile_needed","symbol":symbol,"period":period,
		"reason":"closed_bar_mismatch","from":first,"to":last,
	},outboundReliable)
}

func projectAuditRows(rows []NormalizedCandlestick, session SessionMode) []NormalizedCandlestick {
	out:=make([]NormalizedCandlestick,0,len(rows))
	for _,b:=range rows {
		if candleSessionMatches(session,b.Session) { out=append(out,b) }
	}
	return out
}

func validAuditCandle(b NormalizedCandlestick) bool {
	if b.Time <= 0 || b.Volume < 0 || !knownTradeSession(b.Session) { return false }
	for _,p:=range []float64{b.Open,b.High,b.Low,b.Close} {
		if p<=0 || math.IsNaN(p) || math.IsInf(p,0) { return false }
	}
	return b.Low<=min(b.Open,b.Close) && b.High>=max(b.Open,b.Close)
}

// A vendor row absent from the retained range is not a gap before its oldest
// row. A missing trailing closed bucket, however, is detectable even with a
// healthy socket and no subsequent push. to is inclusive (Unix seconds).
func closedCandleDifference(live, vendor []NormalizedCandlestick, period PeriodKey, requestedAt time.Time) (first,last int64, compared int) {
	if len(live)==0 || !isMinutePeriod(period) { return }
	cutoff:=requestedAt.Add(-time.Duration(periodMinutes(period))*time.Minute-15*time.Second).Unix()
	for _,b:=range vendor {
		if !validAuditCandle(b) || b.Time>cutoff || b.Time<live[0].Time { continue }
		compared++
		i,ok:=slices.BinarySearchFunc(live,b,compareCandleIdentity)
		if ok {
			a:=live[i]
			if validAuditCandle(a) && a.Open==b.Open && a.High==b.High && a.Low==b.Low &&
				a.Close==b.Close && a.Volume==b.Volume { continue }
		}
		if first==0 || b.Time<first { first=b.Time }
		if b.Time>last { last=b.Time }
	}
	return
}
