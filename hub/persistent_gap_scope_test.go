package hub

import (
 "context"
 "sync/atomic"
 "testing"
 "time"

 "github.com/One-Piecs/longbridge-hub/v2/hub/persistence"
)

func TestPersistentLiveGapRevokesBoundedAndUnknownProof(t *testing.T){
 cfg,p,now:=persistentFixture(t)
 p.respectCursor=true
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
 defer g.Close()
 ctx:=context.Background()
 opts:=historyFixtureOpts(p,0,9,false)
 far:=historyFixtureOpts(p,30,39,false)
 for _,q:=range []HistoryKlineOptions{opts,far}{
  if _,_,err:=g.GetHistoryCandlesticks(ctx,q);err!=nil{t.Fatal(err)}
 }
 k,_,ok:=g.persistentKey(ctx,opts.Symbol,opts.Period,opts.Adjust,opts.Session);if !ok{t.Fatal("scope")}
 r:=persistence.Range{From:p.rows[0].Time,To:p.rows[9].Time}
 farRange:=persistence.Range{From:p.rows[30].Time,To:p.rows[39].Time}
 push:=func(gap *CandleGap){
  g.Subscriptions.handleCandlestickPush(NormalizedPushCandlestick{Symbol:"SOXL.US",Period:Period1m,Candlestick:NormalizedCandlestick{Ambiguous:true},Gap:gap})
  waitSharedRecovery(t,func()bool{return g.persistent.dirtyPending.Load()==0})
  if g.persistent.unsafe.Load(){t.Fatal("gap invalidation failed")}
 }
 push(&CandleGap{From:p.rows[5].Time,To:p.rows[3].Time,Reason:"late_out_of_window"})
 got,err:=g.persistent.store.ReadRange(ctx,k,r);if err!=nil||got.Covered||len(got.Bars)!=10{t.Fatal("bounded gap proof or rows",err)}
 got,err=g.persistent.store.ReadRange(ctx,k,farRange);if err!=nil||!got.Covered{t.Fatal("disjoint proof lost",err)}
 push(&CandleGap{From:p.rows[5].Time,Reason:"ingress_overflow"})
 got,err=g.persistent.store.ReadRange(ctx,k,farRange);if err!=nil||got.Covered||len(got.Bars)!=10{t.Fatal("unknown gap retained proof or lost rows",err)}
 before:=p.history
 if _,_,err=g.GetHistoryCandlesticks(ctx,far);err!=nil||p.history!=before+1{t.Fatal("gap not revalidated",err)}
 if _,_,err=g.GetHistoryCandlesticks(ctx,far);err!=nil||p.history!=before+1{t.Fatal("verified proof not reusable",err)}
}

type scopedWireFixture struct{
 *persistentTestUpstream
 epoch atomic.Int64
 started chan int64
 release chan struct{}
 calls atomic.Int32
}
func(u *scopedWireFixture)UpstreamEpoch()int64{return u.epoch.Load()}
func(u *scopedWireFixture)CachedPersistentMeta()(UpstreamMeta,bool){
 m:=cloneMeta(u.meta);m.Epoch=u.epoch.Load();return m,true
}
func(u *scopedWireFixture)Meta(context.Context)(UpstreamMeta,error){m,_:=u.CachedPersistentMeta();return m,nil}
func(u *scopedWireFixture)wire(ctx context.Context,n int)([]NormalizedCandlestick,error){
 epoch:=u.epoch.Load();u.calls.Add(1)
 select{case u.started<-epoch:case <-ctx.Done():return nil,ctx.Err()}
 if epoch==1{select{case <-u.release:case <-ctx.Done():return nil,ctx.Err()}}
 return sortCandlesCopy(u.rows[:n]),nil
}
func(u *scopedWireFixture)Candlesticks(ctx context.Context,_ string,_ PeriodKey,n int,_ AdjustMode,_ SessionMode)([]NormalizedCandlestick,error){return u.wire(ctx,n)}
func(u *scopedWireFixture)HistoryCandlesticksByOffset(ctx context.Context,_ string,_ PeriodKey,_ AdjustMode,_ bool,_ string,n int,_ SessionMode)([]NormalizedCandlestick,error){return u.wire(ctx,n)}

func TestPersistentWireRequestsDoNotCrossEpoch(t *testing.T){
 for _,kind:=range []string{"fresh","history","latest","history-serial"}{
  t.Run(kind,func(t *testing.T){
   cfg,p,now:=persistentFixture(t)
   // Two simultaneous history wire calls require two history slots.
   // Keep a separate case exercising the unchanged production default (1).
   if kind=="history"{cfg.HistoryConcurrency=2}
   if kind=="history-serial"&&cfg.HistoryConcurrency!=1{t.Fatal("default history concurrency changed")}
   u:=&scopedWireFixture{persistentTestUpstream:p,started:make(chan int64,4),release:make(chan struct{})}
   u.epoch.Store(1)
   g:=NewMarketGateway(MarketGatewayOptions{Upstream:u,Config:cfg,Now:func()time.Time{return now}})
   defer g.Close()
   ctx,cancel:=context.WithTimeout(t.Context(),5*time.Second);defer cancel()
   request:=func()error{
    switch kind{
    case "fresh":_,err:=g.GetFreshCandlesticks(ctx,"SOXL.US",Period1m,20,AdjustNone,SessionAll,PriorityHigh);return err
    case "latest":_,err:=g.GetCandlesticks(ctx,"SOXL.US",Period1m,20,AdjustNone,SessionAll,PriorityHigh);return err
    default:_,_,err:=g.GetHistoryCandlesticks(ctx,historyFixtureOpts(p,0,19,false));return err
    }
   }
   old,newer:=make(chan error,1),make(chan error,1)
   go func(){old<-request()}()
   select{case epoch:=<-u.started:if epoch!=1{t.Fatal(epoch)};case <-ctx.Done():t.Fatal(ctx.Err())}
   u.epoch.Store(2)
   go func(){newer<-request()}()
   if kind=="history-serial"{
    // Distinct singleflight entries must exist even though the rate
    // limiter deliberately serializes actual history wire dispatch.
    waitSharedRecovery(t,func()bool{
     stats:=g.Limiter.Stats()
     return g.sfCandles.PendingCount()==2&&stats.HistoryInFlight==1&&stats.QueuedHigh==1
    })
    if u.calls.Load()!=1{t.Fatal("default history concurrency exceeded")}
    close(u.release)
   }
   select{case epoch:=<-u.started:if epoch!=2{t.Fatal(epoch)};case <-ctx.Done():t.Fatal("new request did not reach its own wire dispatch")}
   if err:=<-newer;err!=nil{t.Fatal("new request failed",err)}
   if kind!="history-serial"{close(u.release)}
   err:=<-old
   e,ok:=err.(*HubError);if !ok||e.Code!="CANDLE_SCOPE_CHANGED"{t.Fatalf("old response escaped: %v",err)}
   if u.calls.Load()!=2{t.Fatal("unexpected wire count")}
  })
 }
}
