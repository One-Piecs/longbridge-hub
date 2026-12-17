package hub

import(
 "testing"
 "time"

 "github.com/One-Piecs/longbridge-hub/v2/hub/persistence"
)

func TestFreshDenseAccumulatesWithoutServingDisk(t *testing.T){
 cfg,p,now:=persistentFixture(t)
 p.rows=denseFixture(now.Unix()-201*60,201)
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
 ctx:=t.Context()
 got,err:=g.GetFreshCandlesticks(ctx,"SOXL.US",Period1m,200,AdjustNone,SessionAll,PriorityHigh)
 if err!=nil||got.Source!="upstream"||len(got.Candles)!=200||len(p.counts)!=1||p.counts[0]!=200{t.Fatal("fresh contract",err,p.counts)}
 if g.persistent.freshWrites.Load()!=1||g.persistent.freshRows.Load()!=199{t.Fatal("closed proof not accumulated",g.persistent.health())}
 k,_,ok:=g.cachedPersistentKey(ctx,"SOXL.US",Period1m,AdjustNone,SessionAll);if !ok{t.Fatal("scope")}
 r:=persistence.Range{From:p.rows[1].Time,To:p.rows[199].Time}
 snap,err:=g.persistent.store.ReadRange(ctx,k,r)
 if err!=nil||!snap.Covered||len(snap.Bars)!=199{t.Fatal("missing closed proof",err,len(snap.Bars))}
 forming,err:=g.persistent.store.ReadRange(ctx,k,persistence.Range{From:p.rows[200].Time,To:p.rows[200].Time})
 if err!=nil||forming.Covered||len(forming.Bars)!=0{t.Fatal("forming row persisted",err)}
 p.rows[100].Close=12
 got,err=g.GetFreshCandlesticks(ctx,"SOXL.US",Period1m,200,AdjustNone,SessionAll,PriorityHigh)
 if err!=nil||len(p.counts)!=2||got.Candles[99].Close!=12{t.Fatal("fresh replayed disk",err,p.counts)}
 // A normal exact historical read now reuses the corrected proof.
 p.respectCursor=true
 o:=historyFixtureOpts(p,1,199,false)
 rows,_,err:=g.GetHistoryCandlesticks(ctx,o)
 if err!=nil||p.history!=0||len(rows)!=199||rows[99].Close!=12{t.Fatal("fresh accumulation not reusable",err,p.history)}
}

func TestFreshDenseRejectsSparseAndStaleCut(t *testing.T){
 cfg,p,now:=persistentFixture(t)
 p.rows=denseFixture(now.Unix()-202*60,201)
 // Native vendor page spans a gap. No inferred coverage.
 p.rows[50].Time-=30;p.rows[50].Timestamp=unixToISOUTC(p.rows[50].Time)
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
 ctx:=t.Context()
 if _,err:=g.GetFreshCandlesticks(ctx,"SOXL.US",Period1m,200,AdjustNone,SessionAll,PriorityHigh);err!=nil{t.Fatal(err)}
 if g.persistent.freshWrites.Load()!=0{t.Fatal("sparse page certified")}
 p.rows=denseFixture(now.Unix()-201*60,201)
 cut:=g.captureRejectedPage(ctx,"SOXL.US",Period1m,AdjustNone,SessionAll);if cut==nil{t.Fatal("cut")}
 v:=g.persistent.dirtyVersion.Load()
 if err:=g.persistent.store.MarkDirty(ctx,cut.key,persistence.Range{From:p.rows[1].Time,To:p.rows[199].Time});err!=nil{t.Fatal(err)}
 result:=freshCandleResult{cut:cut,wireRows:p.rows[1:]}
 if g.persistFreshDense(ctx,result,v)||g.persistent.freshWrites.Load()!=0{t.Fatal("stale cut certified")}
 if g.persistent.unsafe.Load(){t.Fatal("normal stale cut marked unsafe")}
}
