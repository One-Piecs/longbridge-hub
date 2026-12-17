package hub

import (
	"context"
	"math"
	"reflect"
	"slices"
	"time"
)

const (
	candleAuditPage = 20
	candleAuditTick = 5 * time.Second
	candleAuditActiveInterval = time.Minute
	candleAuditIdleInterval = 5 * time.Minute
)

// Audits use an optional closed-row repair contract. A forming candle cannot
// be rebased without a vendor trade cut; it remains on the live path.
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
		if !h.candleAuditEligibleLocked(k, sub) || !candleAuditDue(sub, now) {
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
	before:=slices.Clone(h.liveCandles[key].bars)
	repairer,_:=h.upstream.(closedCandleRepairer)
	var cut *candleAuditCut
	if repairer!=nil {cut=repairer.captureCandleAudit(symbol,period)}
	// A shared vendor request must not predate this local repair cut.
	cutAt:=time.Now()
	h.mu.Unlock()

	ctx, cancel := context.WithTimeout(h.ctx, 10*time.Second)
	defer cancel()
	var diskObs *cacheObservation
	if h.persistentAudit != nil { diskObs = h.persistentAudit.beginPersistentAudit(ctx,symbol,period,session,epoch) }
	diskCut := time.Now()
	var rows []NormalizedCandlestick
	var err error
	if h.freshCandles!=nil{
		var result freshCandleResult
		result,_,err=h.freshCandles.fetch(ctx,symbol,period,candleAuditPage,AdjustNone,session,PriorityLow)
		// A client may already have started the shared fetch before our
		// repair cut. Never rebase closed history from that older cut.
		if err==nil&&result.started.Before(cutAt){err=errFreshCandleBeforeCut}
		if diskObs!=nil && result.started.Before(diskCut) {
			h.persistentAudit.persistent.auditSkippedCut.Add(1)
			diskObs=nil
		}
		rows=result.rows
	}else{
		rows,err=ScheduleTyped(h.limiter,ctx,PriorityLow,"ws.audit_candles",func(c context.Context)([]NormalizedCandlestick,error){
			return h.upstream.Candlesticks(c,symbol,period,candleAuditPage,AdjustNone,session)
		})
	}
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
	// Only closed rows, with a matching cut on both sides, may be repaired.
	diffs,compared:=auditCandidates(live.bars,rows,period,now,target.auditPending)
	if compared==0 {h.candleAuditFailures++;h.mu.Unlock();return}
	if len(diffs)==0 {h.mu.Unlock();if diskObs!=nil { h.persistentAudit.finishPersistentAudit(ctx,diskObs,rows) };return}
	h.candleAuditMismatches++
	var candidates []NormalizedCandlestick
	for _,row:=range diffs {
		k:=barRevisionKey{time:row.Time,session:row.Session}
		target.markAuditPending(k)
		old,was:=slices.BinarySearchFunc(before,row,compareCandleIdentity)
		cur,found:=slices.BinarySearchFunc(live.bars,row,compareCandleIdentity)
		if was!=found || (found && !reflect.DeepEqual(before[old],live.bars[cur])) {continue}
		if found {row.Revision=max(row.Revision,live.bars[cur].Revision)}
		candidates=append(candidates,row)
	}
	var repaired []NormalizedCandlestick
	if repairer!=nil && cut!=nil {
		repaired=repairer.repairClosedCandles(cut,candidates,now)
		for _,row:=range repaired {
			var outcome candleMergeOutcome
			live.bars,outcome=mergeCandleSeries(live.bars,row)
			if outcome==candleMergeInserted || outcome==candleMergeReplaced {
				delete(target.auditPending,barRevisionKey{time:row.Time,session:row.Session})
			}
		}
	}
	target.auditMismatch=target.auditOverflow || len(target.auditPending)>0
	// A correction and a repair hint use a distinct frame: legacy clients
	// cannot accidentally treat historical data as a fresh trade signal.
	type notice struct{ws OutboundSocket; frame map[string]any}
	var notices []notice
	for c:=range h.clients {
		requested,ok:=c.candleKeys[key]
		if !c.Reliable || !ok {continue}
		affected:=projectAuditRows(diffs,requested)
		if len(affected)==0 && !target.auditOverflow {continue}
		var first,last int64
		for _,row:=range affected {if first==0||row.Time<first{first=row.Time};last=max(last,row.Time)}
		frame:=map[string]any{
			"type":"candle_reconcile_needed","symbol":symbol,"period":period,
			"reason":"closed_bar_mismatch","from":first,"to":last,
			"repairedCandles":projectAuditRows(repaired,requested),
			"pendingTimes":target.auditTimes(requested),
			"pendingOverflow":target.auditOverflow,
		}
		if h.queueOrSendCandleNoticeLocked(c,key,frame){notices=append(notices,notice{c.WS,frame})}
	}
	h.mu.Unlock()
	for _,n:=range notices {h.sendJSONClass(n.ws,n.frame,outboundReliable)}
	if diskObs!=nil { h.persistentAudit.finishPersistentAudit(ctx,diskObs,rows) }
}

func (s *candleSubEntry) markAuditPending(k barRevisionKey)bool {
	s.auditMismatch=true
	if s.auditPending==nil {s.auditPending=make(map[barRevisionKey]struct{})}
	if _,ok:=s.auditPending[k];ok{return false}
	if len(s.auditPending)>=maxCandleRing {
		firstOverflow:=!s.auditOverflow
		s.auditOverflow=true
		return firstOverflow
	}
	s.auditPending[k]=struct{}{}
	return true
}

func (h *SubscriptionHub) noteLateRepairedCandle(key string,event NormalizedPushCandlestick){
	h.mu.Lock()
	sub:=h.candleSubs[key]
	if sub!=nil && h.persistentAudit!=nil { h.persistentAudit.persistent.enqueueDirty(event.Symbol,event.Period,event.Candlestick.Time) }
	if sub==nil || !sub.markAuditPending(barRevisionKey{time:event.Candlestick.Time,session:event.Candlestick.Session}) {h.mu.Unlock();return}
	frame:=map[string]any{
		"type":"candle_reconcile_needed","symbol":event.Symbol,"period":event.Period,
		"reason":"closed_bar_mismatch","from":event.Candlestick.Time,"to":event.Candlestick.Time,
		"pendingTimes":[]int64{event.Candlestick.Time},"pendingOverflow":sub.auditOverflow,
	}
	targets:=h.matchingClientsLocked(func(c *ClientSession)bool{
		mode,ok:=c.candleKeys[key]
		return c.Reliable && ok && (candleSessionMatches(mode,event.Candlestick.Session)||sub.auditOverflow) &&
			h.queueOrSendCandleNoticeLocked(c,key,frame)
	})
	h.mu.Unlock()
	h.broadcastTargetsClass(targets,frame,outboundReliable)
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
	rows,n:=auditCandidates(live,vendor,period,requestedAt,nil)
	for _,b:=range rows {
		if first==0 || b.Time<first {first=b.Time}
		last=max(last,b.Time)
	}
	return first,last,n
}

func auditCandidates(live,vendor []NormalizedCandlestick,period PeriodKey,requestedAt time.Time,pending map[barRevisionKey]struct{})([]NormalizedCandlestick,int){
	if len(live)==0 || !isMinutePeriod(period) {return nil,0}
	cutoff:=requestedAt.Add(-time.Duration(periodMinutes(period))*time.Minute-15*time.Second).Unix()
	var out []NormalizedCandlestick
	compared:=0
	seen:=make(map[barRevisionKey]struct{})
	for _,b:=range vendor {
		if !validAuditCandle(b) || b.Time>cutoff || b.Time<live[0].Time {continue}
		key:=barRevisionKey{time:b.Time,session:b.Session}
		if _,ok:=seen[key];ok {return nil,0} // ambiguous vendor page
		seen[key]=struct{}{}
		compared++
		i,ok:=slices.BinarySearchFunc(live,b,compareCandleIdentity)
		_,dirty:=pending[key]
		if ok && !dirty {
			a:=live[i]
			if !a.Ambiguous && validAuditCandle(a) && a.Open==b.Open && a.High==b.High && a.Low==b.Low &&
				a.Close==b.Close && a.Volume==b.Volume {continue}
		}
		out=append(out,b)
	}
	return out,compared
}

func(s *candleSubEntry)auditTimes(mode SessionMode)[]int64{
	out:=make([]int64,0,len(s.auditPending))
	for k:=range s.auditPending{
		if candleSessionMatches(mode,k.session){out=append(out,k.time)}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// Caller holds the hub lock. An overflow is not an exact range.
func(s *candleSubEntry)auditNotice(mode SessionMode)map[string]any{
	times:=s.auditTimes(mode)
	if len(times)==0 && !s.auditOverflow{return nil}
	var from,to int64
	if len(times)>0{from,to=times[0],times[len(times)-1]}
	return map[string]any{
		"type":"candle_reconcile_needed","symbol":s.symbol,"period":s.period,
		"reason":"closed_bar_mismatch","from":from,"to":to,
		"pendingTimes":times,"pendingOverflow":s.auditOverflow,
	}
}

// The snapshot publisher drains these reliable notices before releasing
// the subscription's pending event queue. A bounded queue failure closes
// the client rather than silently discarding a correction or integrity mark.
// Caller holds h.mu; payload must be immutable after enqueue.
func(h *SubscriptionHub)queueOrSendCandleNoticeLocked(c *ClientSession,key string,frame map[string]any)bool{
	p:=c.candlePending[key]
	if p==nil{return true}
	if !p.overflow{
		if len(p.notices)+len(p.events)>=maxCandleRing{
			p.overflow=true
			p.notices=nil
			p.events=nil
		}else{p.notices=append(p.notices,frame)}
	}
	return false
}
