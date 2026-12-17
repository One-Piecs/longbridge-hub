package hub

import (
 "context"
 "testing"
 "time"
)

type cachedScopeFixture struct{
 *persistentTestUpstream
 cached bool
 profileCalls int
}
func(u *cachedScopeFixture)CachedPersistentMeta()(UpstreamMeta,bool){return cloneMeta(u.meta),u.cached}
func(u *cachedScopeFixture)Meta(ctx context.Context)(UpstreamMeta,error){
 u.profileCalls++
 return u.persistentTestUpstream.Meta(ctx)
}

func TestPersistentTTLPermissionScopeAndNoProfileWireOnHit(t *testing.T){
 cfg,p,now:=persistentFixture(t);p.meta.Packages=entitlementFixture(now)
 u:=&cachedScopeFixture{persistentTestUpstream:p,cached:true}
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:u,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
 ctx:=context.Background()
 get:=func()KlineResult{
  t.Helper()
  got,err:=g.GetCandlesticks(ctx,"SOXL.US",Period1m,10,AdjustNone,SessionAll,PriorityHigh);if err!=nil{t.Fatal(err)};return got
 }
 if got:=get();got.Source!="upstream"{t.Fatal("cold source",got.Source)}
 if got:=get();got.Source!="cache"||u.profileCalls!=0{t.Fatal("hot TTL refreshed profile",u.profileCalls)}
 p.meta.MemberID=new(int64(8))
 p.rows[55].Close=12
 if got:=get();got.Source!="upstream"||got.Candles[3].Close!=12{t.Fatal("cross-account TTL hit")}
 if got:=get();got.Source!="cache"{t.Fatal("new account TTL not populated")}
 p.meta.QuoteLevel="changed"
 if got:=get();got.Source!="upstream"{t.Fatal("old permission TTL hit")}
 p.meta.Epoch++
 if got:=get();got.Source!="upstream"{t.Fatal("old epoch TTL hit")}
 p.meta.Packages[0].EndAt=now.Format(time.RFC3339)
 if got:=get();got.Source!="upstream"{t.Fatal("expired permission TTL hit")}
 if u.profileCalls!=0{t.Fatalf("unexpected profile refresh: %d",u.profileCalls)}
}

func TestPersistentHistoryHotReadUsesCachedProfileOnly(t *testing.T){
 cfg,p,now:=persistentFixture(t);p.respectCursor=true
 u:=&cachedScopeFixture{persistentTestUpstream:p,cached:true}
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:u,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
 ctx:=context.Background()
 opts:=historyFixtureOpts(p,0,9,false)
 if _,_,err:=g.GetHistoryCandlesticks(ctx,opts);err!=nil{t.Fatal(err)}
 if _,_,err:=g.GetHistoryCandlesticks(ctx,opts);err!=nil||p.history!=1||u.profileCalls!=0{t.Fatal("hot history used wire",err)}
 u.cached=false
 if _,_,err:=g.GetHistoryCandlesticks(ctx,opts);err!=nil||p.history!=2{t.Fatal("unknown profile reused history",err)}
 if u.profileCalls==0{t.Fatal("cold refresh path missing")}
}

func TestPersistentCachedProfileDuringRecoveryCannotAuthorizeCache(t *testing.T){
 cfg,p,now:=persistentFixture(t)
 u:=&cachedScopeFixture{persistentTestUpstream:p,cached:true}
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:u,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
 ctx:=context.Background()
 for _,state:=range []string{RecoveryStateReconnecting,RecoveryStateResubscribing,RecoveryStateRecovering,RecoveryStateDegraded}{
  p.meta.RecoveryState=state
  if _,_,ok:=g.cachedPersistentKey(ctx,"SOXL.US",Period1m,AdjustNone,SessionAll);ok{t.Fatal("recovery scope authorized",state)}
  if _,_,_,ok:=g.candleTTLKey(ctx,"key","SOXL.US",Period1m,AdjustNone,SessionAll);ok{t.Fatal("recovery TTL authorized",state)}
 }
 p.meta.RecoveryState=RecoveryStateReady
 if _,_,ok:=g.cachedPersistentKey(ctx,"SOXL.US",Period1m,AdjustNone,SessionAll);!ok{t.Fatal("ready scope blocked")}
}
