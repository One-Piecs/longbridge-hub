package hub

import (
	"context"
	"time"

	"github.com/One-Piecs/longbridge-hub/v2/hub/persistence"
)

type diskDirty struct { symbol string; period PeriodKey; at int64 }

// Called under the live lock: no disk, network, wait, or per-tick goroutine.
// Pending work disables disk reuse until durable invalidation completes.
func(p *persistentCache) enqueueDirty(symbol string,period PeriodKey,at int64) {
	if p==nil || p.store==nil || !persistentNativePeriod(period) {return}
	p.dirtyPending.Add(1)
	p.dirtyVersion.Add(1)
	select {
	case p.dirtyQ<-diskDirty{symbol,period,at}:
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
		select {
		case d:=<-p.dirtyQ: p.applyDirty(d)
		case <-ticker.C:
			if p.dirtyPending.Load()==0 && !p.unsafe.Load(){p.maintain(time.Now())}
		case <-p.stopDirty:
			for {
				select {case d:=<-p.dirtyQ:p.applyDirty(d);default:return}
			}
		}
	}
}

func(p *persistentCache) applyDirty(d diskDirty) {
	ctx,cancel:=context.WithTimeout(context.Background(),persistentIOTimeout)
	defer cancel()
	if err:=p.store.InvalidateSymbol(ctx,d.symbol,string(d.period),d.at);err!=nil {
		p.failures.Add(1)
		p.unsafe.Store(true)
	}
	p.dirtyPending.Add(-1)
}

// This runs only on the existing single low-priority audit worker, outside
// h.mu. Reserve the durable observation before the actual vendor fetch.
func(g *MarketGateway) beginPersistentAudit(ctx context.Context,symbol string,period PeriodKey,session SessionMode,epoch int64)*cacheObservation {
	if persistentStep(period)<=0{return nil}
	k,e,ok:=g.persistentKey(ctx,symbol,period,AdjustNone,session)
	if !ok || e!=epoch {return nil}
	return g.observe(ctx,k,e)
}

func(g *MarketGateway) finishPersistentAudit(ctx context.Context,o *cacheObservation,rows []NormalizedCandlestick) {
	if o==nil || !g.sameCacheScope(ctx,o) {return}
	rows=sortCandlesCopy(rows)
	step:=persistentStep(PeriodKey(o.key.Period))
	if step<=0{return}
	end:=len(rows)
	for end>0 && rows[end-1].Time>o.start.Unix()-step-15 {end--}
	if end==0{return}
	// Only exact dense closed vendor pages establish coverage. A sparse page
	// invalidates its bounded range, rather than asserting no-trade intervals.
	closed:=rows[:end]
	r:=persistence.Range{From:closed[0].Time,To:closed[len(closed)-1].Time}
	o.wanted=r
	valid:=nativeDenseRows(closed,SessionMode(o.key.Session),step)
	if step==60 {valid=exactHistoryRows(closed,r,SessionMode(o.key.Session))}
	if !valid {
		g.invalidateHistory(ctx,o)
		return
	}
	if g.saveDiskProof(ctx,o,closed,o.start) {
		g.persistent.auditWrites.Add(1)
		g.persistent.auditRows.Add(int64(len(closed)))
		return
	}
}
