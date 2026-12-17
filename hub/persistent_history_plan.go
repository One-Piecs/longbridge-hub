package hub

import (
	"context"
	"errors"
	"time"

	"github.com/One-Piecs/longbridge-hub/v2/hub/persistence"
)

// A plan can prove dense timestamp coverage without inferring missing market
// sessions. An observed contiguous session-label change is allowed for history;
// no elapsed closed-market or no-trade interval is synthesized.
type historyFillPlan struct {
	rows []NormalizedCandlestick
	known []bool
	missing, first, last int
	age time.Time
}

func exactHistoryRows(rows []NormalizedCandlestick,r persistence.Range,session SessionMode) bool {
	if r.From<=0 || r.To<r.From || (r.To-r.From)%60!=0 || int64(len(rows))!=(r.To-r.From)/60+1 { return false }
	for i,b:=range rows {
		if b.Time!=r.From+int64(i)*60 || !eligibleDiskRow(b,session) { return false }
	}
	return true
}

func(g *MarketGateway) planHistory(ctx context.Context,k persistence.Series,r persistence.Range)(historyFillPlan,bool) {
	step:=persistentStep(PeriodKey(k.Period))
	if step<=0 || r.From<=0 || r.To<r.From || (r.To-r.From)%step!=0 || r.To-r.From>=1000*step { return historyFillPlan{},false }
	io,cancel:=context.WithTimeout(ctx,persistentIOTimeout)
	defer cancel()
	v,err:=g.persistent.store.ReadFragments(io,k,r)
	if err!=nil { g.persistent.failures.Add(1);return historyFillPlan{},false }
	n:=int((r.To-r.From)/step)+1
	plan:=historyFillPlan{rows:make([]NormalizedCandlestick,n),known:make([]bool,n),first:-1,last:-1,age:g.now()}
	seen:=make([]bool,n)
	ages:=make([]time.Time,n)
	now:=g.now()
	for _,proof:=range v.Proofs {
		age,ok:=proofTime(proof.Evidence,now)
		if !ok || (proof.Range.From-r.From)%step!=0 || (proof.Range.To-proof.Range.From)%step!=0 {continue}
		lo,hi:=max(r.From,proof.Range.From),min(r.To,proof.Range.To)
		if lo>hi {continue}
		first:=int((lo-r.From+step-1)/step)
		last:=int((hi-r.From)/step)
		for i:=first;i<=last;i++ {if age.After(ages[i]) {ages[i]=age}}
	}
	for _,b:=range fromDisk(v.Bars) {
		if b.Time<r.From || b.Time>r.To || (b.Time-r.From)%step!=0 { return historyFillPlan{},false }
		i:=int((b.Time-r.From)/step)
		if seen[i] || !eligibleDiskRow(b,SessionMode(k.Session)) { return historyFillPlan{},false }
		seen[i]=true
		newest:=ages[i]
		if newest.IsZero() { continue }
		plan.rows[i]=b
		plan.known[i]=true
		if newest.Before(plan.age) { plan.age=newest }
	}
	for i,known:=range plan.known {
		if !known { plan.missing++;if plan.first<0 { plan.first=i };plan.last=i }
	}
	return plan,true
}

func(g *MarketGateway) invalidateHistory(ctx context.Context,o *cacheObservation) {
	if o==nil { return }
	g.persistent.ttlSlot(o.key.Symbol,PeriodKey(o.key.Period)).bump()
	io,cancel:=context.WithTimeout(ctx,persistentIOTimeout)
	defer cancel()
	var err error
	if o.auditSiblingGeneration!=nil{
		err=g.persistent.store.InvalidateAuditObservation(io,o.key,o.token,*o.auditSiblingGeneration,o.wanted)
	}else{err=g.persistent.store.InvalidateObservation(io,o.key,o.token,o.wanted)}
	if err!=nil && !errors.Is(err,persistence.ErrStale) { g.persistent.failures.Add(1);g.persistent.unsafe.Store(true) }
}

// fillPersistentHistory is inside the existing history singleflight, after the
// quota guard. At most one contiguous gap is fetched, with one known overlap
// on either available boundary. Multiple gaps or sparse vendor data fall back.
// A failed wire request is returned, not retried with an additional full query.
func(g *MarketGateway) fillPersistentHistory(ctx context.Context,o *cacheObservation,opts HistoryKlineOptions,priority Priority)([]NormalizedCandlestick,bool,error) {
	if o==nil { return nil,false,nil }
	plan,ok:=g.planHistory(ctx,o.key,o.wanted)
	if !ok { return nil,false,nil }
	n:=len(plan.rows)
	if plan.missing==0 {
		if !g.sameCacheScope(ctx,o) { return nil,false,nil }
		g.persistent.hits.Add(1)
		return plan.rows,true,nil
	}
	if plan.missing==n || plan.last-plan.first+1!=plan.missing { return nil,false,nil }
	lo,hi:=max(0,plan.first-1),min(n-1,plan.last+1)
	if hi-lo+1>=n { return nil,false,nil }
	sub:=opts
	sub.Count=hi-lo+1
	r:=persistence.Range{From:o.wanted.From+int64(lo)*60,To:o.wanted.From+int64(hi)*60}
	anchor:=r.To
	if opts.Forward { anchor=r.From }
	sub.Datetime=time.Unix(anchor,0).In(tzNewYork).Format("2006-01-02 15:04")
	if check,valid:=g.historyDiskRange(sub);!valid || check!=r { return nil,false,nil }
	rejectedCut:=g.captureRejectedPage(ctx,sub.Symbol,sub.Period,sub.Adjust,sub.Session)
	rows,err:=diagnoseCandleTask(&g.candleDiagnostics.historyGapTask,g.Limiter,ctx,priority,"history_candlesticks",func(inner context.Context)([]NormalizedCandlestick,error){
		return g.upstream.HistoryCandlesticksByOffset(inner,sub.Symbol,sub.Period,sub.Adjust,sub.Forward,sub.Datetime,sub.Count,sub.Session)
	})
	g.rejectVendorPage(ctx,sub.Symbol,sub.Period,sub.Adjust,sub.Session,rejectedCut,err)
	if err!=nil { return nil,false,err }
	rows=sortCandlesCopy(rows)
	if !exactHistoryRows(rows,r,SessionMode(o.key.Session)) { g.invalidateHistory(ctx,o);return nil,false,nil }
	for i,b:=range rows {
		j:=lo+i
		if plan.known[j] && !sameDiskBar(plan.rows[j],b) { g.invalidateHistory(ctx,o);return nil,false,nil }
		plan.rows[j]=b
		plan.known[j]=true
	}
	o.observed=rows
	if !exactHistoryRows(plan.rows,o.wanted,SessionMode(o.key.Session)) || !g.saveDiskProof(ctx,o,plan.rows,plan.age) { return nil,false,nil }
	g.persistent.hits.Add(1)
	g.persistent.gapFills.Add(1)
	return plan.rows,true,nil
}
