package hub

import (
	"context"
	"time"

	"github.com/One-Piecs/longbridge-hub/v2/hub/persistence"
)

type diskDirty struct { symbol string; period PeriodKey; at,to int64; transport bool }

// Called under the live lock: no disk, network, wait, or per-tick goroutine.
// Pending work disables disk reuse until durable invalidation completes.
func(p *persistentCache) enqueueDirty(symbol string,period PeriodKey,at int64) {
	if p==nil || p.store==nil || !persistentNativePeriod(period) {return}
	p.dirtyPending.Add(1)
	p.ttlSlot(symbol,period).bump()
	p.dirtyVersion.Add(1)
	p.queueDirty(diskDirty{symbol:symbol,period:period,at:at,to:at})
}

// Gap endpoints may be reversed (late out-of-window) or unknown. Include
// boundary buckets; a malformed/unknown bound invalidates this whole series.
func(p *persistentCache) enqueueCandleGap(symbol string,period PeriodKey,gap *CandleGap){
	if p==nil||p.store==nil||!persistentNativePeriod(period)||MustDetectMarket(symbol)!=MarketUS{return}
	var from,to int64
	if gap!=nil&&gap.From>0&&gap.To>0{
		from,to=min(gap.From,gap.To),max(gap.From,gap.To)
		step:=persistentStep(period)
		if step>0{from-=from%step;to-=to%step}
		// Calendar buckets cannot be aligned by a fixed seconds grid.
		if step<=0||from<=0{from,to=0,0}
	}
	p.dirtyPending.Add(1)
	p.ttlSlot(symbol,period).bump()
	p.dirtyVersion.Add(1)
	p.queueDirty(diskDirty{symbol:symbol,period:period,at:from,to:to})
}

// Called only for an advancing transport notification, under h.mu. No
// SQLite/network work here. The global version fences already admitted
// readers; pending blocks new disk reads until revocation is durable.
func(p *persistentCache) enqueueTransportDirty(){
	if p==nil||p.store==nil{return}
	p.dirtyPending.Add(1)
	p.dirtyVersion.Add(1)
	for i:=range p.ttlVersions{p.ttlVersions[i].Add(1)}
	p.queueDirty(diskDirty{transport:true})
}

func(p *persistentCache) queueDirty(d diskDirty){
	select {
	case p.dirtyQ<-d:
	default:
		p.unsafe.Store(true)
		p.dirtyOverflow.Add(1)
		p.dirtyPending.Add(-1)
	}
}

func(p *persistentCache) runDirty() {
	defer close(p.dirtyDone)
	ticker:=time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		// A dirty event blocks reuse immediately; service invalidation before
		// optional accumulation whenever work is already queued.
		select{case d:=<-p.dirtyQ:p.applyDirty(d);continue;default:}
		select {
		case d:=<-p.dirtyQ: p.applyDirty(d)
		case w:=<-p.freshQ: w.apply()
		case <-ticker.C:
			if p.dirtyPending.Load()==0 && !p.unsafe.Load(){p.maintain(time.Now())}
		case <-p.stopDirty:
			for {
				select {case d:=<-p.dirtyQ:p.applyDirty(d);default:
					// Optional accumulation can be abandoned on shutdown;
					// never abandon required invalidations.
					for{select{case <-p.freshQ:p.freshWritePending.Add(-1);p.freshWriteDropped.Add(1);default:return}}
				}
			}
		}
	}
}

func(p *persistentCache) applyDirty(d diskDirty) {
	ctx,cancel:=context.WithTimeout(context.Background(),persistentIOTimeout)
	defer cancel()
	var err error
	if d.transport{
		err=p.store.RevokeTransportProofs(ctx)
		if err==nil{p.epochInvalidations.Add(1)}
	}else{err=p.store.InvalidateSymbolGap(ctx,d.symbol,string(d.period),d.at,d.to)}
	if err!=nil {
		p.failures.Add(1)
		p.unsafe.Store(true)
	}
	p.dirtyPending.Add(-1)
}

// This runs only on the existing single low-priority audit worker, outside
// h.mu. Reserve the durable observation before the actual vendor fetch.
func(g *MarketGateway) beginPersistentAudit(ctx context.Context,symbol string,period PeriodKey,session SessionMode,epoch int64)*cacheObservation {
	p:=g.persistent
	if p==nil||persistentStep(period)<=0{return nil}
	// The native upstream deliberately emits no epoch callback for its first
	// connection. SubscriptionHub therefore starts at 0 while Meta reports 1.
	// Bridge only that specific initial generation, using a pre-fetch live
	// epoch sample; never adopt a later unobserved reconnect or weaken the
	// observation's subsequent real-epoch and dirty-version fences.
	if source,ok:=g.upstream.(interface{UpstreamEpoch() int64});ok{
		current:=source.UpstreamEpoch()
		if epoch==0&&current==1{epoch=1}
		if current!=epoch{p.auditSkippedEpoch.Add(1);return nil}
	}
	k,e,ok:=g.persistentKey(ctx,symbol,period,AdjustNone,session)
	if !ok{p.auditSkippedScope.Add(1);return nil}
	if e!=epoch{p.auditSkippedEpoch.Add(1);return nil}
	o:=g.observeWithAudit(ctx,k,e,true)
	if o==nil{p.auditSkippedScope.Add(1)}
	return o
}

func(g *MarketGateway) finishPersistentAudit(ctx context.Context,o *cacheObservation,rows []NormalizedCandlestick) {
	if o==nil{return}
	if !g.sameCacheScope(ctx,o){g.persistent.auditSkippedScope.Add(1);return}
	rows=sortCandlesCopy(rows)
	step:=persistentStep(PeriodKey(o.key.Period))
	if step<=0{g.persistent.auditSkippedPage.Add(1);return}
	end:=len(rows)
	for end>0 && rows[end-1].Time>o.start.Unix()-step-15 {end--}
	if end==0{g.persistent.auditSkippedPage.Add(1);return}
	// Only exact dense closed vendor pages establish coverage. A sparse page
	// invalidates its bounded range, rather than asserting no-trade intervals.
	closed:=rows[:end]
	r:=persistence.Range{From:closed[0].Time,To:closed[len(closed)-1].Time}
	o.wanted=r
	valid:=nativeDenseRows(closed,SessionMode(o.key.Session),step)
	if step==60 {valid=exactHistoryRows(closed,r,SessionMode(o.key.Session))}
	if !valid {
		g.persistent.auditSkippedPage.Add(1)
		g.invalidateHistory(ctx,o)
		return
	}
	g.persistent.ttlSlot(o.key.Symbol,PeriodKey(o.key.Period)).bump()
	if g.saveDiskProof(ctx,o,closed,o.start) {
		g.persistent.auditWrites.Add(1)
		g.persistent.auditRows.Add(int64(len(closed)))
		return
	}
	g.persistent.auditSkippedCommit.Add(1)
}
