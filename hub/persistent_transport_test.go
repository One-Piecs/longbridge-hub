package hub

import (
 "context"
 "errors"
 "testing"
 "time"

 "github.com/One-Piecs/longbridge-hub/v2/hub/persistence"
)

func TestPersistentTransportEpochRevalidatesHistoryAndKeepsRows(t *testing.T){
 cfg,p,now:=persistentFixture(t)
 p.respectCursor=true
 p.meta.Epoch=1
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
 defer g.Close()
 ctx:=context.Background()
 opts:=historyFixtureOpts(p,0,19,false)
 for _,mode:=range []SessionMode{SessionAll,SessionIntraday}{
  q:=opts;q.Session=mode
  if _,_,err:=g.GetHistoryCandlesticks(ctx,q);err!=nil{t.Fatal(err)}
 }
 k,_,ok:=g.persistentKey(ctx,opts.Symbol,opts.Period,opts.Adjust,opts.Session)
 if !ok{t.Fatal("scope")}
 old:=g.observe(ctx,k,1)
 if old==nil{t.Fatal("old observation missing")}
 r:=persistence.Range{From:p.rows[0].Time,To:p.rows[19].Time}
 before:=p.history
 if _,_,err:=g.GetHistoryCandlesticks(ctx,opts);err!=nil||p.history!=before{t.Fatal("warm read missed",err)}
 p.meta.Epoch=2
 p.getListeners().OnEpochChange(2)
 waitSharedRecovery(t,func()bool{return g.persistent.dirtyPending.Load()==0})
 if g.persistent.epochInvalidations.Load()!=1||g.persistent.unsafe.Load(){t.Fatal("epoch revocation failed")}
 if g.sameCacheScope(ctx,old){t.Fatal("old cut survived")}
 for _,mode:=range []SessionMode{SessionAll,SessionIntraday}{
  view:=k;view.Session=string(mode)
  v,err:=g.persistent.store.ReadRange(ctx,view,r)
  if err!=nil||v.Covered||len(v.Bars)!=20{t.Fatalf("old proof or lost rows: %+v %v",v,err)}
 }
 if err:=g.persistent.store.Commit(ctx,k,old.token,toDisk(p.rows[:20]),&persistence.Proof{Range:r,Evidence:"stale"});!errors.Is(err,persistence.ErrStale){t.Fatal("old durable token survived",err)}
 p.rows[4].Close=12
 for _,mode:=range []SessionMode{SessionAll,SessionIntraday}{
  q:=opts;q.Session=mode
  got,_,err:=g.GetHistoryCandlesticks(ctx,q)
  if err!=nil||len(got)!=20||got[4].Close!=12{t.Fatal("revalidation failed",err)}
  calls:=p.history
  if _,_,err=g.GetHistoryCandlesticks(ctx,q);err!=nil||p.history!=calls{t.Fatal("revalidated history not reusable",err)}
 }
 if p.history!=before+2{t.Fatalf("unexpected wire history %d",p.history)}
 // Duplicate notifications do not repeatedly revoke a newly verified page.
 p.getListeners().OnEpochChange(2)
 if g.persistent.epochInvalidations.Load()!=1||g.persistent.dirtyPending.Load()!=0{t.Fatal("duplicate epoch invalidation")}
 if _,_,err:=g.GetHistoryCandlesticks(ctx,opts);err!=nil||p.history!=before+2{t.Fatal("duplicate epoch erased proof",err)}
}

func TestTransportDirtyPendingAndOverflowFailClosed(t *testing.T){
 cfg,p,now:=persistentFixture(t)
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
 defer g.Close()
 q:=&persistentCache{store:g.persistent.store,dirtyQ:make(chan diskDirty,1)}
 slot:=q.ttlSlot("SOXL.US",Period1m)
 q.enqueueTransportDirty()
 if q.dirtyPending.Load()!=1||q.dirtyVersion.Load()!=1||slot.load()!=1{t.Fatal("pending fence missing")}
 q.enqueueTransportDirty()
 if !q.unsafe.Load()||q.dirtyOverflow.Load()!=1||q.dirtyPending.Load()!=1{t.Fatal("overflow unsafe gate missing")}
 item:=<-q.dirtyQ
 if !item.transport{t.Fatal("not transport work")}
 q.applyDirty(item)
 if q.dirtyPending.Load()!=0||q.epochInvalidations.Load()!=1||!q.unsafe.Load(){t.Fatal("overflow must remain unsafe")}
}

func TestTransportDirtyStoreFailureStaysUnsafe(t *testing.T){
 cfg,p,now:=persistentFixture(t)
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
 defer g.Close()
 if err:=g.persistent.store.Close();err!=nil{t.Fatal(err)}
 g.persistent.enqueueTransportDirty()
 waitSharedRecovery(t,func()bool{return g.persistent.dirtyPending.Load()==0})
 if !g.persistent.unsafe.Load()||g.persistent.epochInvalidations.Load()!=0||g.persistent.failures.Load()==0{t.Fatal("failed revocation reused proof")}
}
