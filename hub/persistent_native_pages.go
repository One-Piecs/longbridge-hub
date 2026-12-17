package hub

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/One-Piecs/longbridge-hub/v2/hub/persistence"
)

// Native periods are stored independently. No synthetic aggregation. Daily
// and longer periods use a conservative 8-day finality window for daily/weekly
// and are excluded for month/quarter/year until their semantics are verified.
func persistentNativePeriod(p PeriodKey)bool{
	switch p {case Period1m,Period2m,Period3m,Period5m,Period10m,Period15m,Period20m,Period30m,Period45m,Period1h,Period2h,Period3h,Period4h,Period1d,Period1w:return true};return false
}

func nativeClosedBefore(p PeriodKey,at time.Time)int64{
	if p==Period1d || p==Period1w{return at.Add(-8*24*time.Hour).Unix()}
	return at.Unix()-int64(periodMinutes(p))*60-15
}

func(g *MarketGateway) nativePageRequest(opts HistoryKlineOptions)(string,time.Time,int,bool){
	if opts.Mode!="offset" || !persistentNativePeriod(opts.Period) || opts.Adjust!=AdjustNone || MustDetectMarket(opts.Symbol)!=MarketUS{return "",time.Time{},0,false}
	c:=g.HistoryCursorContract(opts.Datetime)
	if !c.Verified() || c.Timezone!=HistoryCursorTimezoneMarketLocal || c.Boundary!=HistoryCursorBoundaryInclusive || c.SecondsDropped{return "",time.Time{},0,false}
	v:=strings.ReplaceAll(opts.Datetime,"T"," ")
	if len(v)==19 && strings.HasSuffix(v,":00"){v=v[:16]}
	at,err:=time.ParseInLocation("2006-01-02 15:04",v,tzNewYork)
	if err!=nil || at.In(tzNewYork).Format("2006-01-02 15:04")!=v{return "",time.Time{},0,false}
	if at.Add(time.Hour).In(tzNewYork).Format("2006-01-02 15:04")==v || at.Add(-time.Hour).In(tzNewYork).Format("2006-01-02 15:04")==v{return "",time.Time{},0,false}
	n:=opts.Count
	if n<=0{n=200}
	if n>1000 || at.Unix()>nativeClosedBefore(opts.Period,g.now()){return "",time.Time{},0,false}
	// A new cursor-contract version cannot replay an old manifest.
	return fmt.Sprintf("%s:%t:%s:%d",c.Version,opts.Forward,v,n),at,n,true
}

func nativePageRows(rows []NormalizedCandlestick,opts HistoryKlineOptions,anchor time.Time,n int,at time.Time)bool{
	if len(rows)!=n || n<1{return false}
	// Require actual anchor identity. Never infer that a request landing in
	// a closure selects the nearest bar in either direction.
	if opts.Forward && rows[0].Time!=anchor.Unix() || !opts.Forward && rows[n-1].Time!=anchor.Unix(){return false}
	cut:=nativeClosedBefore(opts.Period,at)
	for i,b:=range rows{
		if !eligibleDiskRow(b,opts.Session) || b.Time>cut || (i>0 && b.Time<=rows[i-1].Time){return false}
	}
	return true
}

func(g *MarketGateway) persistentPageRead(ctx context.Context,opts HistoryKlineOptions)([]NormalizedCandlestick,bool){
	if g.persistent==nil || g.persistent.store==nil{return nil,false}
	request,anchor,n,ok:=g.nativePageRequest(opts)
	if !ok{return nil,false}
	k,epoch,ok:=g.cachedPersistentKey(ctx,opts.Symbol,opts.Period,opts.Adjust,opts.Session)
	if !ok{return nil,false}
	version:=g.persistent.dirtyVersion.Load()
	io,cancel:=context.WithTimeout(ctx,persistentIOTimeout)
	defer cancel()
	bars,hit,err:=g.persistent.store.ReadPage(io,k,request,g.now().Add(-persistentProofAge).Unix(),g.now().Unix())
	if err!=nil{g.persistent.failures.Add(1);return nil,false}
	if !hit{return nil,false}
	rows:=fromDisk(bars)
	if !nativePageRows(rows,opts,anchor,n,g.now()) || !g.sameCacheScope(ctx,&cacheObservation{key:k,epoch:epoch,dirtyVersion:version}){return nil,false}
	g.persistent.hits.Add(1)
	g.persistent.pageHits.Add(1)
	return rows,true
}

func(g *MarketGateway) persistentPageBegin(ctx context.Context,opts HistoryKlineOptions,dense *cacheObservation)*cacheObservation{
	if g.persistent==nil || g.persistent.store==nil{return nil}
	if _,_,_,ok:=g.nativePageRequest(opts);!ok{return nil}
	if dense!=nil{return dense}
	k,epoch,ok:=g.persistentKey(ctx,opts.Symbol,opts.Period,opts.Adjust,opts.Session)
	if !ok{return nil}
	return g.observe(ctx,k,epoch)
}

func(g *MarketGateway) persistentPageCommit(ctx context.Context,o *cacheObservation,opts HistoryKlineOptions,rows []NormalizedCandlestick){
	if o==nil || !g.sameCacheScope(ctx,o){return}
	request,anchor,n,ok:=g.nativePageRequest(opts)
	if !ok{return}
	rows=sortCandlesCopy(rows)
	g.persistent.ttlSlot(o.key.Symbol,PeriodKey(o.key.Period)).bump()
	io,cancel:=context.WithTimeout(ctx,persistentIOTimeout)
	defer cancel()
	if !nativePageRows(rows,opts,anchor,n,o.start){
		if err:=g.persistent.store.RejectPage(io,o.key,o.token,request);err!=nil && !errors.Is(err,persistence.ErrStale){g.persistent.failures.Add(1);g.persistent.unsafe.Store(true)}
		return
	}
	var err error
	if o.auditSiblingGeneration!=nil{err=g.persistent.store.CommitObservedPage(io,o.key,o.token,*o.auditSiblingGeneration,request,o.start.Unix(),toDisk(rows))}else{err=g.persistent.store.CommitPage(io,o.key,o.token,request,o.start.Unix(),toDisk(rows))}
	if err!=nil{
		if !errors.Is(err,persistence.ErrStale){g.persistent.failures.Add(1);g.persistent.unsafe.Store(true)}
		return
	}
	g.persistent.pageWrites.Add(1)
}
