package hub

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v2/hub/persistence"
)

func TestPersistentAuditAccumulatesAndRevises(t *testing.T) {
	cfg,p,now:=persistentFixture(t)
	ctx:=context.Background()
	g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
	defer g.Close()
	// Seed a wide closed range with an ordinary historical fetch.
	p.respectCursor=true
	if _,_,err:=g.GetHistoryCandlesticks(ctx,historyFixtureOpts(p,0,39,false));err!=nil{t.Fatal(err)}
	o:=g.beginPersistentAudit(ctx,"SOXL.US",Period1m,SessionAll,0)
	if o==nil{t.Fatal("audit not admitted")}
	p.rows[35].Close=12
	g.finishPersistentAudit(ctx,o,p.rows[30:50])
	if g.persistent.auditWrites.Load()!=1 || g.persistent.auditRows.Load()!=20 {t.Fatal("audit not stored")}
	got,_,err:=g.GetHistoryCandlesticks(ctx,historyFixtureOpts(p,0,49,false))
	if err!=nil || len(got)!=50 || got[35].Close!=12 || p.history!=1 {t.Fatalf("audit union: len=%d calls=%d err=%v",len(got),p.history,err)}
}

func TestPersistentDirtyWorkerInvalidatesBothViews(t *testing.T) {
	cfg,p,now:=persistentFixture(t)
	g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
	defer g.Close()
	ctx:=context.Background()
	for _,session:=range []SessionMode{SessionAll,SessionIntraday}{
		o:=g.beginPersistentAudit(ctx,"SOXL.US",Period1m,session,0)
		if o==nil{t.Fatal("audit not admitted")}
		g.finishPersistentAudit(ctx,o,p.rows[:10])
	}
	k,_,ok:=g.persistentKey(ctx,"SOXL.US",Period1m,AdjustNone,SessionAll)
	if !ok{t.Fatal("scope")}
	r:=persistence.Range{From:p.rows[0].Time,To:p.rows[9].Time}
	g.persistent.enqueueDirty("SOXL.US",Period1m,p.rows[4].Time)
	deadline:=time.Now().Add(2*time.Second)
	for g.persistent.dirtyPending.Load()!=0 && time.Now().Before(deadline){time.Sleep(time.Millisecond)}
	if g.persistent.dirtyPending.Load()!=0 || g.persistent.unsafe.Load(){t.Fatal("dirty worker failed")}
	for _,mode:=range []SessionMode{SessionAll,SessionIntraday}{
		k.Session=string(mode)
		v,err:=g.persistent.store.ReadRange(ctx,k,r)
		if err!=nil || v.Covered || len(v.Bars)!=10 {t.Fatalf("invalidation: %+v %v",v,err)}
	}
}

func TestPersistentDirtyOverflowFailsClosed(t *testing.T) {
	cfg,p,now:=persistentFixture(t)
	ctx:=context.Background()
	g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
	defer g.Close()
	// Standalone bounded queue, with no draining worker, to force overflow
	// deterministically without touching the real worker's queue.
	q:=&persistentCache{store:g.persistent.store,dirtyQ:make(chan diskDirty,1)}
	q.enqueueDirty("SOXL.US",Period1m,p.rows[0].Time)
	q.enqueueDirty("SOXL.US",Period1m,p.rows[1].Time)
	if !q.unsafe.Load() || q.dirtyOverflow.Load()!=1 || q.dirtyPending.Load()!=1{t.Fatal("overflow did not fail closed")}
	// Original gateway remains functional with the cache marked unsafe.
	g.persistent.unsafe.Store(true)
	if _,_,ok:=g.persistentKey(ctx,"SOXL.US",Period1m,AdjustNone,SessionAll);ok{t.Fatal("unsafe scope served")}
	if _,err:=g.GetCandlesticks(ctx,"SOXL.US",Period1m,60,AdjustNone,SessionAll,PriorityHigh);err!=nil{t.Fatal(err)}
}

func TestPersistentUncleanRunDropsProofNotRows(t *testing.T) {
	cfg,p,now:=persistentFixture(t)
	ctx:=context.Background()
	g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
	o:=g.beginPersistentAudit(ctx,"SOXL.US",Period1m,SessionAll,0)
	if o==nil{g.Close();t.Fatal("audit not admitted")}
	g.finishPersistentAudit(ctx,o,p.rows[:10])
	k:=o.key
	g.persistent.unsafe.Store(true) // leaves the durable run marker active
	g.Close()
	g=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
	defer g.Close()
	v,err:=g.persistent.store.ReadRange(ctx,k,persistence.Range{From:p.rows[0].Time,To:p.rows[9].Time})
	if err!=nil || v.Covered || len(v.Bars)!=10{t.Fatalf("unclean restart: %+v %v",v,err)}
}

func TestPersistentDirtyVersionFencesReadAfterDrain(t *testing.T) {
	cfg,p,now:=persistentFixture(t)
	g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
	defer g.Close()
	ctx:=context.Background()
	o:=g.beginPersistentAudit(ctx,"SOXL.US",Period1m,SessionAll,0)
	if o==nil{t.Fatal("audit not admitted")}
	g.persistent.enqueueDirty("SOXL.US",Period1m,p.rows[0].Time)
	deadline:=time.Now().Add(2*time.Second)
	for g.persistent.dirtyPending.Load()!=0 && time.Now().Before(deadline){time.Sleep(time.Millisecond)}
	if g.persistent.dirtyPending.Load()!=0 || g.persistent.unsafe.Load(){t.Fatal("dirty worker failed")}
	if g.sameCacheScope(ctx,o){t.Fatal("old in-memory observation survived drained invalidation")}
	g.finishPersistentAudit(ctx,o,p.rows[:10])
	if g.persistent.auditWrites.Load()!=0{t.Fatal("stale audit wrote after drain")}
}


// Model native Longbridge: first connection has actual epoch 1 but does not
// send OnEpochChange to the SubscriptionHub. No live epoch state is modified.
type initialEpochPersistentUpstream struct{*persistentTestUpstream}
func(u *initialEpochPersistentUpstream) UpstreamEpoch()int64{return u.meta.Epoch}

func TestPersistentAuditNativeInitialEpoch(t *testing.T){
	cfg,p,now:=persistentFixture(t)
	p.meta.Epoch=1
	u:=&initialEpochPersistentUpstream{p}
	ctx:=context.Background()
	g:=NewMarketGateway(MarketGatewayOptions{Upstream:u,Config:cfg,Now:func()time.Time{return now}})
	defer g.Close()
	o:=g.beginPersistentAudit(ctx,"SOXL.US",Period1m,SessionAll,0)
	if o==nil||o.epoch!=1{t.Fatal("initial native epoch not admitted")}
	g.finishPersistentAudit(ctx,o,p.rows[:20])
	if g.persistent.auditWrites.Load()!=1||g.persistent.auditRows.Load()!=20{t.Fatal("initial native audit did not persist")}
	snap,err:=g.persistent.store.ReadRange(ctx,o.key,persistence.Range{From:p.rows[0].Time,To:p.rows[19].Time})
	if err!=nil||!snap.Covered||len(snap.Bars)!=20{t.Fatalf("missing durable proof: %+v %v",snap,err)}
	// Old live epoch must not authorize a later generation even if the
	// reconnect callback has not yet reached SubscriptionHub.
	p.meta.Epoch=2
	if g.beginPersistentAudit(ctx,"SOXL.US",Period1m,SessionAll,0)!=nil{t.Fatal("unobserved reconnect admitted")}
	if g.beginPersistentAudit(ctx,"SOXL.US",Period1m,SessionAll,1)!=nil{t.Fatal("stale epoch admitted")}
	if g.persistent.auditSkippedEpoch.Load()!=2{t.Fatal("epoch skip not reported")}
	o=g.beginPersistentAudit(ctx,"SOXL.US",Period1m,SessionAll,2)
	if o==nil{t.Fatal("matching reconnect epoch rejected")}
	p.meta.Epoch=3
	g.finishPersistentAudit(ctx,o,p.rows[20:40])
	if g.persistent.auditWrites.Load()!=1||g.persistent.auditSkippedScope.Load()!=1{t.Fatal("in-flight old generation committed")}
}
func TestPersistentAuditInitialEpochStillRejectsSparsePage(t *testing.T){
	cfg,p,now:=persistentFixture(t)
	p.meta.Epoch=1
	g:=NewMarketGateway(MarketGatewayOptions{Upstream:&initialEpochPersistentUpstream{p},Config:cfg,Now:func()time.Time{return now}})
	defer g.Close()
	ctx:=context.Background()
	o:=g.beginPersistentAudit(ctx,"SOXL.US",Period1m,SessionAll,0)
	if o==nil{t.Fatal("initial audit not admitted")}
	g.finishPersistentAudit(ctx,o,[]NormalizedCandlestick{p.rows[0],p.rows[2]})
	if g.persistent.auditWrites.Load()!=0||g.persistent.auditSkippedPage.Load()!=1{t.Fatal("sparse page accepted or not reported")}
}


func TestPersistentAuditRevisionForcesOtherViewHistoryMiss(t *testing.T){
	cfg,p,now:=persistentFixture(t)
	p.respectCursor=true
	g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
	defer g.Close()
	ctx:=context.Background()
	all:=historyFixtureOpts(p,0,9,false)
	rth:=all;rth.Session=SessionIntraday
	for _,opts:=range []HistoryKlineOptions{all,rth}{
		if _,_,err:=g.GetHistoryCandlesticks(ctx,opts);err!=nil{t.Fatal(err)}
	}
	if p.history!=2{t.Fatal("seed")}
	o:=g.beginPersistentAudit(ctx,"SOXL.US",Period1m,SessionAll,0)
	if o==nil{t.Fatal("audit cut")}
	p.rows[4].Close=12
	g.finishPersistentAudit(ctx,o,p.rows[:10])
	if g.persistent.auditWrites.Load()!=1{t.Fatal("audit write")}
	got,_,err:=g.GetHistoryCandlesticks(ctx,rth)
	if err!=nil||len(got)!=10||got[4].Close!=12||p.history!=3{t.Fatalf("sibling stale history: calls=%d err=%v",p.history,err)}
	if _,_,err=g.GetHistoryCandlesticks(ctx,rth);err!=nil||p.history!=3{t.Fatal("new proof not reusable",err)}
}
func TestPersistentHistoryRejectsOffPhaseNativeProof(t *testing.T){
	cfg,p,now:=persistentFixture(t)
	g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
	defer g.Close()
	ctx:=context.Background()
	k,_,ok:=g.persistentKey(ctx,"SOXL.US",Period5m,AdjustNone,SessionAll)
	if !ok{t.Fatal("scope")}
	rows:=[]NormalizedCandlestick{p.rows[5],p.rows[10]}
	r:=persistence.Range{From:rows[0].Time,To:rows[1].Time}
	n,err:=g.persistent.store.BeginObservation(ctx,k);if err!=nil{t.Fatal(err)}
	if err=g.persistent.store.Commit(ctx,k,n,toDisk(rows),&persistence.Proof{Range:persistence.Range{From:r.From-60,To:r.To+240},Evidence:"dense-v1:"+fmt.Sprint(now.Unix())});err!=nil{t.Fatal(err)}
	plan,ok:=g.planHistory(ctx,k,r)
	if !ok||plan.missing!=2{t.Fatalf("off-phase proof accepted: %+v",plan)}
}
