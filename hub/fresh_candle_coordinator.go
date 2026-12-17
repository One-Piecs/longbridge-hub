package hub

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"
)

var errFreshCandleBeforeCut=errors.New("shared candle snapshot started before audit cut")

type freshCandleResult struct{
	rows []NormalizedCandlestick
	started time.Time
	cut *rejectedPageObservation
	wireRows []NormalizedCandlestick // before caller-specific truncation
}

// Only in-flight work is shared; finished results are never reused as
// fresh snapshots. The existing limiter remains the global admission gate.
type freshCandleCoordinator struct{
	upstream UpstreamQuoteClient
	limiter *PriorityRateLimiter
	sf *Singleflight[freshCandleResult]
	persistence *MarketGateway // optional, shared wire leader only
	diagnostic candleTaskCounter
	widerJoined,widerReused,widerFallbacks atomic.Uint64
 widerDecisions [widerDecisionLimit]atomic.Uint64
}

func newFreshCandleCoordinator(upstream UpstreamQuoteClient,limiter *PriorityRateLimiter)*freshCandleCoordinator{
	return &freshCandleCoordinator{upstream:upstream,limiter:limiter,sf:NewSingleflight[freshCandleResult]()}
}

func(c *freshCandleCoordinator)fetch(ctx context.Context,symbol string,period PeriodKey,count int,adjust AdjustMode,session SessionMode,priority Priority)(freshCandleResult,bool,error){
	return c.fetchWithWider(ctx,symbol,period,count,adjust,session,priority,false)
}

// Only HTTP Fresh can join a larger queued page. Internal closed-row
// audits retain their exact-size request and their independent repair cut.
func(c *freshCandleCoordinator) fetchHTTP(ctx context.Context,symbol string,period PeriodKey,count int,adjust AdjustMode,session SessionMode,priority Priority)(freshCandleResult,bool,error){
	return c.fetchWithWider(ctx,symbol,period,count,adjust,session,priority,true)
}

func(c *freshCandleCoordinator) fetchWithWider(ctx context.Context,symbol string,period PeriodKey,count int,adjust AdjustMode,session SessionMode,priority Priority,allowWider bool)(freshCandleResult,bool,error){
	wireCount:=count
	if count>0&&count<=candleAuditPage&&adjust==AdjustNone&&session==SessionAll&&MustDetectMarket(symbol)==MarketUS&&isMinutePeriod(period){
		wireCount=candleAuditPage
	}
	scope:=c.persistence.requestScope(ctx,symbol,period,adjust,session)
	keyFor:=func(n int)string{return scope.key(fmt.Sprintf("%s:%s:%d:%s:%s",symbol,period,n,adjust,session))}
	key:=keyFor(wireCount)
	work:=func(sharedCtx context.Context)(freshCandleResult,error){
		if !scope.current(c.persistence,sharedCtx,symbol,period,adjust,session){return freshCandleResult{},changedCandleScope()}
		var cut *rejectedPageObservation
		var accumulation *cacheObservation
		if c.persistence!=nil{
			cut=c.persistence.captureRejectedPage(sharedCtx,symbol,period,adjust,session)
			// A positive source fence is required even for a previously empty
			// series. A gap must be able to invalidate an in-flight write.
			if cut!=nil&&wireCount>=200&&persistentObservedWindowPeriod(period){
				accumulation=c.persistence.observe(sharedCtx,cut.key,cut.epoch)
				if accumulation!=nil{
					cut.cut.Source=accumulation.token
					cut.cut.Sibling=*accumulation.auditSiblingGeneration
					cut.started=accumulation.start
				}
			}
		}
		result,err:=diagnoseCandleTask(&c.diagnostic,c.limiter,sharedCtx,priority,"candlesticks",func(inner context.Context)(freshCandleResult,error){
			sealCrossJoin(inner)
			// The scheduler may have delayed this task across a transport
			// or permission transition. Do not spend quota on the old cut.
			if err:=inner.Err();err!=nil{return freshCandleResult{},err}
			if !scope.current(c.persistence,inner,symbol,period,adjust,session){return freshCandleResult{},changedCandleScope()}
			started:=time.Now()
			rows,err:=c.upstream.Candlesticks(inner,symbol,period,wireCount,adjust,session)
			return freshCandleResult{rows:sortCandlesCopy(rows),started:started},err
		})
		if !scope.current(c.persistence,sharedCtx,symbol,period,adjust,session){return freshCandleResult{},changedCandleScope()}
		if c.persistence!=nil{c.persistence.rejectVendorPage(sharedCtx,symbol,period,adjust,session,cut,err)}
		result.cut=cut
		result.wireRows=result.rows
		// Preserve synchronous conflict revocation, but keep optional history
		// accumulation off the Fresh response's disk-write critical path.
		if err==nil&&accumulation!=nil{
			if next:=c.persistence.compareFreshWindowForWrite(sharedCtx,result,accumulation);next!=nil{
				c.persistence.queueFreshWindow(sharedCtx,next,result.wireRows,wireCount)
			}else{c.persistence.persistent.freshWriteSkipped.Add(1)}
			result.cut=nil // comparison belongs to the wire leader only
		}
		return result,err
	}
	var result freshCandleResult
	var shared bool
	var err error
	// A small request may use the suffix of a full, real larger vendor
	// page only if it joined before dispatch in the identical known scope.
	// No completed result, reverse widening, synthetic rows or audit join.
	decision:=widerNotHTTP
 if allowWider{
  decision=classifyFreshWider(scope,symbol,period,adjust,session,wireCount)
  if decision!=widerEligible{c.widerDecisions[decision].Add(1)}
 }
 if decision==widerEligible{
		widths:=[]int{1000}
		if wireCount<=candleAuditPage{widths=[]int{200,1000}}
		keys:=make([]string,len(widths))
		for i,n:=range widths{keys[i]=keyFor(n)}
		joined,index,joinErr,outcome:=c.sf.tryJoinQueuedObserved(ctx,key,keys,priority)
  c.widerDecisions[outcome].Add(1)
		if index>=0{
			c.widerJoined.Add(1)
			if ctx.Err()!=nil{return freshCandleResult{},true,ctx.Err()}
			if !scope.current(c.persistence,ctx,symbol,period,adjust,session){return freshCandleResult{},true,changedCandleScope()}
			if joinErr==nil&&validWiderFreshPage(joined.rows,widths[index],session){
				c.widerReused.Add(1)
				joined.rows=joined.rows[len(joined.rows)-count:]
				return joined,true,nil
			}
			// A malformed/short wider page must not cause a small request
			// to fail solely because the leader asked for more history.
			// Other errors (including quota, timeout, scope) are not retried.
			if joinErr!=nil&&!invalidVendorPage(joinErr){return freshCandleResult{},true,joinErr}
			c.widerFallbacks.Add(1)
		}else if joinErr!=nil{return freshCandleResult{},false,joinErr}
	}
	if scope.share(){result,shared,err=c.sf.DoPriority(ctx,key,priority,work)}else{result,err=work(ctx)}
	if err!=nil{return freshCandleResult{},shared,err}
	if !scope.current(c.persistence,ctx,symbol,period,adjust,session){return freshCandleResult{},shared,changedCandleScope()}
	if count>0&&len(result.rows)>count{result.rows=result.rows[len(result.rows)-count:]}
	return result,shared,nil
}


func validWiderFreshPage(rows []NormalizedCandlestick,n int,session SessionMode)bool{
	if len(rows)!=n{return false}
	for i,b:=range rows{
		if !eligibleDiskRow(b,session)||(i>0&&b.Time<=rows[i-1].Time){return false}
	}
	return true
}


// One fixed-cardinality decision per HTTP Fresh invocation. Internal
// audits are excluded. Order is deliberately identical to the old
// short-circuit predicate; unknown scope is not an entitlement claim.
type freshWiderDecision int
const(
 widerNotHTTP freshWiderDecision=iota
 widerEligible
 widerScopeUnknown
 widerAdjust
 widerMarket
 widerPeriod
 widerSession
 widerCount
 widerCanceled
 widerExactPending
 widerNoCandidate
 widerSealed
 widerAttached
 widerDecisionLimit
)
var freshWiderNames=[widerDecisionLimit]string{"notHTTP","eligible","scopeUnknown","adjust","market","period","session","count","canceled","exactPending","noCandidate","sealed","attached"}
func classifyFreshWider(scope candleRequestScope,symbol string,period PeriodKey,adjust AdjustMode,session SessionMode,wireCount int)freshWiderDecision{
 switch{
 case !scope.known:return widerScopeUnknown
 case adjust!=AdjustNone:return widerAdjust
 case MustDetectMarket(symbol)!=MarketUS:return widerMarket
 case period!=Period1m&&period!=Period5m:return widerPeriod
 case session!=SessionAll&&session!=SessionIntraday:return widerSession
 case wireCount<=0||(wireCount>candleAuditPage&&wireCount!=200):return widerCount
 default:return widerEligible
 }
}
