package hub

import (
 "context"
 "encoding/json"
 "net/http"
 "net/http/httptest"
 "net/url"
 "testing"
 "time"
)

func TestCacheSeedHTTPZeroWireAndBoundedDisplay(t *testing.T){
 cfg,p,now:=persistentFixture(t);p.respectCursor=true;p.meta.Epoch=1
 cfg.APIToken="seed-test"
 u:=&cachedScopeFixture{persistentTestUpstream:p,cached:true}
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:u,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
 o:=historyFixtureOpts(p,0,19,false)
 scope,ok:=g.freshHistoryScope(t.Context(),o);if !ok{t.Fatal("scope")}
 id:="0123456789abcdef"
 if seed,err:=g.GetCacheSeed(t.Context(),o,scope,id);err!=nil||seed.Hit||len(seed.Candles)!=0||p.history!=0||len(p.counts)!=0||u.profileCalls!=0{t.Fatal("cold seed performed wire",seed,err)}
 if _,_,err:=g.GetHistoryCandlesticks(t.Context(),o);err!=nil{t.Fatal(err)}
 baseline:=p.history
 o.Count=7
 q:=url.Values{"symbol":{o.Symbol},"period":{string(o.Period)},"adjust":{string(o.Adjust)},"session":{string(o.Session)},"count":{"7"},"scope":{scope},"requestId":{id},"seedContract":{CacheSeedContract}}
 call:=func()(int,map[string]any){
  req:=httptest.NewRequest(http.MethodGet,"/v1/kline/cache-seed?"+q.Encode(),nil)
  req.Header.Set("Authorization","Bearer "+cfg.APIToken)
  w:=httptest.NewRecorder();NewHubServer(g,cfg).routesHandler().ServeHTTP(w,req)
  var out map[string]any;if err:=json.Unmarshal(w.Body.Bytes(),&out);err!=nil{t.Fatal(err)}
  return w.Code,out
 }
 status,out:=call()
 if status!=200{t.Fatal(status,out)}
 seed:=out["seed"].(map[string]any)
 if seed["hit"]!=true||seed["fresh"]!=false||seed["complete"]!=false||seed["evidence"]!="dense-v1"||seed["scope"]!=scope||seed["requestId"]!=id||len(seed["candles"].([]any))!=7||seed["lastTime"]!=float64(p.rows[19].Time){t.Fatal("bad display seed",seed)}
 if p.history!=baseline||len(p.counts)!=0||u.profileCalls!=0{t.Fatal("cache hit performed wire")}
 g.persistent.dirtyPending.Add(1)
 got,err:=g.GetCacheSeed(t.Context(),o,scope,id)
 g.persistent.dirtyPending.Add(-1)
 if err!=nil||got.Hit{t.Fatal("dirty read",got,err)}
 g.persistent.unsafe.Store(true)
 got,err=g.GetCacheSeed(t.Context(),o,scope,id)
 g.persistent.unsafe.Store(false)
 if err!=nil||got.Hit{t.Fatal("unsafe read",got,err)}
 u.cached=false
 if got,err=g.GetCacheSeed(t.Context(),o,scope,id);err==nil||got.Hit||u.profileCalls!=0{t.Fatal("expired permission used or refreshed",got,err)}
 u.cached=true
 p.meta.MemberID=new(int64(8))
 if got,err=g.GetCacheSeed(t.Context(),o,scope,id);err==nil||got.Hit{t.Fatal("old scope accepted",got,err)}
 if p.history!=baseline||len(p.counts)!=0||u.profileCalls!=0{t.Fatal("miss performed wire")}
}

func TestCacheSeedExpiresAndDoesNotUseRetainedUnprovedRows(t *testing.T){
 cfg,p,now:=persistentFixture(t);p.respectCursor=true
 u:=&cachedScopeFixture{persistentTestUpstream:p,cached:true}
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:u,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
 o:=historyFixtureOpts(p,0,19,false)
 if _,_,err:=g.GetHistoryCandlesticks(t.Context(),o);err!=nil{t.Fatal(err)}
 scope,ok:=g.freshHistoryScope(t.Context(),o);if !ok{t.Fatal("scope")}
 if seed,err:=g.GetCacheSeed(t.Context(),o,scope,"0123456789abcdef");err!=nil||!seed.Hit{t.Fatal("seed",seed,err)}
 // Revoke proof but retain rows. Cache-only cannot use naked records.
 if err:=g.persistent.store.RevokeTransportProofs(context.Background());err!=nil{t.Fatal(err)}
 if seed,err:=g.GetCacheSeed(t.Context(),o,scope,"0123456789abcdef");err!=nil||seed.Hit{t.Fatal("unproved seed",seed,err)}
 if _,_,err:=g.GetHistoryCandlesticks(t.Context(),o);err!=nil{t.Fatal(err)}
 // Exercise age predicate without racing the maintenance worker's clock:
 // create a separate proof with an explicitly old evidence timestamp.
 k,_,ok:=g.cachedPersistentKey(t.Context(),o.Symbol,o.Period,o.Adjust,o.Session);if !ok{t.Fatal("key")}
 if err:=g.persistent.store.RevokeTransportProofs(context.Background());err!=nil{t.Fatal(err)}
 ob:=g.observe(t.Context(),k,p.meta.Epoch);if ob==nil{t.Fatal("observation")}
 if !g.saveDiskProof(t.Context(),ob,p.rows[:20],now.Add(-2*persistentProofAge)){t.Fatal("old fixture proof")}
 if seed,err:=g.GetCacheSeed(t.Context(),o,scope,"0123456789abcdef");err!=nil||seed.Hit{t.Fatal("expired proof",seed,err)}
 if p.history!=2||u.profileCalls!=0||len(p.counts)!=0{t.Fatal("unexpected wire")}
}
