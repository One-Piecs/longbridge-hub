package hub

import (
	"context"
	"errors"
	"fmt"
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
}

func newFreshCandleCoordinator(upstream UpstreamQuoteClient,limiter *PriorityRateLimiter)*freshCandleCoordinator{
	return &freshCandleCoordinator{upstream:upstream,limiter:limiter,sf:NewSingleflight[freshCandleResult]()}
}

func(c *freshCandleCoordinator)fetch(ctx context.Context,symbol string,period PeriodKey,count int,adjust AdjustMode,session SessionMode,priority Priority)(freshCandleResult,bool,error){
	wireCount:=count
	if count>0&&count<=candleAuditPage&&adjust==AdjustNone&&session==SessionAll&&MustDetectMarket(symbol)==MarketUS&&isMinutePeriod(period){
		wireCount=candleAuditPage
	}
	scope:=c.persistence.requestScope(ctx,symbol,period,adjust,session)
	key:=scope.key(fmt.Sprintf("%s:%s:%d:%s:%s",symbol,period,wireCount,adjust,session))
	work:=func(sharedCtx context.Context)(freshCandleResult,error){
		if !scope.current(c.persistence,sharedCtx,symbol,period,adjust,session){return freshCandleResult{},changedCandleScope()}
		var cut *rejectedPageObservation
		var dirtyVersion uint64
		if c.persistence!=nil{
			if c.persistence.persistent!=nil{dirtyVersion=c.persistence.persistent.dirtyVersion.Load()}
			cut=c.persistence.captureRejectedPage(sharedCtx,symbol,period,adjust,session)
		}
		result,err:=ScheduleTyped(c.limiter,sharedCtx,priority,"candlesticks",func(inner context.Context)(freshCandleResult,error){
			started:=time.Now()
			rows,err:=c.upstream.Candlesticks(inner,symbol,period,wireCount,adjust,session)
			return freshCandleResult{rows:sortCandlesCopy(rows),started:started},err
		})
		if !scope.current(c.persistence,sharedCtx,symbol,period,adjust,session){return freshCandleResult{},changedCandleScope()}
		if c.persistence!=nil{c.persistence.rejectVendorPage(sharedCtx,symbol,period,adjust,session,cut,err)}
		result.cut=cut
		result.wireRows=result.rows
		// Only the shared wire leader can accumulate a large actual snapshot.
		// Small audit/shared pulls keep their existing compare/repair contract.
		if err==nil&&c.persistence!=nil&&wireCount>=200&&c.persistence.persistFreshDense(sharedCtx,result,dirtyVersion){
			result.cut=nil // committed and compared atomically; no replay by waiters
		}
		return result,err
	}
	var result freshCandleResult
	var shared bool
	var err error
	if scope.share(){result,shared,err=c.sf.DoPriority(ctx,key,priority,work)}else{result,err=work(ctx)}
	if err!=nil{return freshCandleResult{},shared,err}
	if !scope.current(c.persistence,ctx,symbol,period,adjust,session){return freshCandleResult{},shared,changedCandleScope()}
	if count>0&&len(result.rows)>count{result.rows=result.rows[len(result.rows)-count:]}
	return result,shared,nil
}
