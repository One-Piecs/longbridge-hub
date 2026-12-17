package hub

import(
 "testing"
 "time"

 "github.com/One-Piecs/longbridge-hub/v2/hub/persistence"
)

func waitFreshWindow(t *testing.T,g *MarketGateway){
 t.Helper()
 waitSharedRecovery(t,func()bool{return g.persistent.freshWritePending.Load()==0})
 if g.persistent.freshWriteErrors.Load()!=0{t.Fatalf("optional write failed: %+v",g.persistent.health())}
}

func TestFreshDenseAccumulatesWithoutServingDisk(t *testing.T){
 cfg,p,now:=persistentFixture(t)
 p.rows=denseFixture(now.Unix()-201*60,201)
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
 ctx:=t.Context()
 request:=func(){
  t.Helper()
  got,err:=g.GetFreshCandlesticks(ctx,"SOXL.US",Period1m,200,AdjustNone,SessionAll,PriorityHigh)
  if err!=nil||got.Source!="upstream"||len(got.Candles)!=200||got.Candles[99].Close!=p.rows[100].Close{t.Fatal("fresh contract",err,p.counts)}
  waitFreshWindow(t,g)
 }
 request()
 if len(p.counts)!=1||p.counts[0]!=200||g.persistent.freshWrites.Load()!=1||g.persistent.freshRows.Load()!=199{t.Fatalf("closed proof not accumulated: %+v",g.persistent.health())}
 k,_,ok:=g.cachedPersistentKey(ctx,"SOXL.US",Period1m,AdjustNone,SessionAll);if !ok{t.Fatal("scope")}
 r:=persistence.Range{From:p.rows[1].Time,To:p.rows[199].Time}
 snap,err:=g.persistent.store.ReadRange(ctx,k,r)
 if err!=nil||!snap.Covered||len(snap.Bars)!=199{t.Fatal("missing closed proof",err,len(snap.Bars))}
 forming,err:=g.persistent.store.ReadRange(ctx,k,persistence.Range{From:p.rows[200].Time,To:p.rows[200].Time})
 if err!=nil||forming.Covered||len(forming.Bars)!=0{t.Fatal("forming row persisted",err)}
 p.rows[100].Close=12
 request()
 // Synchronous compare revokes contradicted proofs. The optional writer
 // must not acquire a new cut for that same response.
 snap,err=g.persistent.store.ReadRange(ctx,k,r)
 if err!=nil||snap.Covered||g.persistent.freshWrites.Load()!=1{t.Fatal("old proof survived revision",err)}
 // Another independent Fresh must rebuild the whole corrected window,
 // not acquire a new fence for the earlier response. Do not depend on
 // the optional synchronous 100ms historical cache-write succeeding
 // under CI contention: that path may return valid data without caching.
 request()
 if len(p.counts)!=3||g.persistent.freshWrites.Load()!=2{t.Fatalf("fresh revalidation did not rebuild window: %+v",g.persistent.health())}
 snap,err=g.persistent.store.ReadRange(ctx,k,r)
 if err!=nil||!snap.Covered||len(snap.Bars)!=199||snap.Bars[99].Close!=12{t.Fatal("corrected dense proof missing",err)}
 p.respectCursor=true
 o:=historyFixtureOpts(p,1,199,false)
 rows,_,err:=g.GetHistoryCandlesticks(ctx,o)
 if err!=nil||p.history!=0||len(rows)!=199||rows[99].Close!=12{t.Fatal("repaired history not reusable",err,p.history)}
 if len(p.counts)!=3{t.Fatal("fresh reused disk",p.counts)}
}

func TestFreshWindowRejectsMalformedAndStaleCut(t *testing.T){
 cfg,p,now:=persistentFixture(t)
 p.rows=denseFixture(now.Unix()-202*60,201)
 p.rows[50].Time-=30;p.rows[50].Timestamp=unixToISOUTC(p.rows[50].Time)
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
 ctx:=t.Context()
 if _,err:=g.GetFreshCandlesticks(ctx,"SOXL.US",Period1m,200,AdjustNone,SessionAll,PriorityHigh);err!=nil{t.Fatal(err)}
 waitFreshWindow(t,g)
 if g.persistent.freshWrites.Load()!=0{t.Fatal("malformed page certified")}
 p.rows=denseFixture(now.Unix()-201*60,201)
 k,epoch,ok:=g.cachedPersistentKey(ctx,"SOXL.US",Period1m,AdjustNone,SessionAll);if !ok{t.Fatal("key")}
 o:=g.observe(ctx,k,epoch);if o==nil{t.Fatal("cut")}
 if err:=g.persistent.store.MarkDirty(ctx,k,persistence.Range{From:p.rows[1].Time,To:p.rows[199].Time});err!=nil{t.Fatal(err)}
 g.queueFreshWindow(ctx,o,p.rows[1:],200)
 waitFreshWindow(t,g)
 if g.persistent.freshWrites.Load()!=0||g.persistent.unsafe.Load(){t.Fatal("stale cut certified or marked unsafe")}
}
