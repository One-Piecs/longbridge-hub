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

func TestFreshHistoryContractHTTPBypassesProof(t *testing.T){
 cfg,p,now:=persistentFixture(t)
 p.respectCursor=true
 p.meta.Epoch=1
 cfg.APIToken="fresh-history-test"
 u:=&cachedScopeFixture{persistentTestUpstream:p,cached:true}
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:u,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
 opts:=historyFixtureOpts(p,0,9,false)
 if _,_,err:=g.GetHistoryCandlesticks(t.Context(),opts);err!=nil{t.Fatal(err)}
 s:=NewHubServer(g,cfg)
 q:=url.Values{"symbol":{opts.Symbol},"period":{string(opts.Period)},"adjust":{string(opts.Adjust)},"session":{string(opts.Session)},"mode":{"offset"},"datetime":{opts.Datetime},"count":{"10"}}
 call:=func(path string,values url.Values)(int,map[string]any){
  t.Helper()
  req:=httptest.NewRequest(http.MethodGet,path+"?"+values.Encode(),nil)
  req.Header.Set("Authorization","Bearer "+cfg.APIToken)
  w:=httptest.NewRecorder();s.routesHandler().ServeHTTP(w,req)
  var out map[string]any
  if err:=json.Unmarshal(w.Body.Bytes(),&out);err!=nil{t.Fatal(err)}
  return w.Code,out
 }
 status,cap:=call("/v1/kline/cache-capabilities",q)
 scope,ok:=cap["scope"].(string)
 if status!=200||cap["ready"]!=true||cap["freshHistoryContract"]!=FreshHistoryContract||!ok||len(scope)!=64||u.profileCalls!=0{t.Fatal("capability",status,cap,u.profileCalls)}
 status,normal:=call("/v1/kline/history",q)
 if status!=200||normal["observation"]!=nil||normal["fresh"]!=nil||p.history!=1{t.Fatal("legacy shape or cache",status,p.history)}
 p.rows[4].Close=12
 q.Set("fresh","1")
 q.Set("freshContract",FreshHistoryContract)
 q.Set("scope",scope)
 q.Set("requestId","0123456789abcdef")
 status,fresh:=call("/v1/kline/history",q)
 if status!=200||fresh["fresh"]!=true||fresh["source"]!="upstream"||fresh["coalesced"]!=false||p.history!=2{t.Fatal("fresh did not reach vendor",status,fresh,p.history)}
 att,ok:=fresh["observation"].(map[string]any)
 if !ok||att["contract"]!=FreshHistoryContract||att["scope"]!=scope||att["requestId"]!=q.Get("requestId"){t.Fatal("attestation",att)}
 if fresh["candles"].([]any)[4].(map[string]any)["close"]!=float64(12){t.Fatal("stale proof returned")}
 q.Set("requestId","fedcba9876543210")
 if status,_=call("/v1/kline/history",q);status!=200||p.history!=3{t.Fatal("fresh reused older result")}
 q.Set("freshContract","unknown")
 if status,_=call("/v1/kline/history",q);status!=400||p.history!=3{t.Fatal("unsupported contract not rejected")}
 q.Set("freshContract",FreshHistoryContract)
 p.meta.MemberID=new(int64(8))
 if status,_=call("/v1/kline/history",q);status!=503||p.history!=3{t.Fatal("old account token accepted")}
 u.cached=false
 if status,cap=call("/v1/kline/cache-capabilities",q);status!=200||cap["ready"]!=false||u.profileCalls!=0{t.Fatal("unknown scope triggered wire",cap,u.profileCalls)}
}

func TestFreshHistoryQuotaAndInvalidRowNeverFallBack(t *testing.T){
 cfg,p,now:=persistentFixture(t);p.respectCursor=true;p.meta.Epoch=1
 u:=&cachedScopeFixture{persistentTestUpstream:p,cached:true}
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:u,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
 ctx:=t.Context();opts:=historyFixtureOpts(p,0,9,false)
 if _,_,err:=g.GetHistoryCandlesticks(ctx,opts);err!=nil{t.Fatal(err)}
 scope,ok:=g.freshHistoryScope(ctx,opts);if !ok{t.Fatal("scope")}
 g.histMu.Lock();g.historyUnsupportedUntil=now.Add(time.Hour);g.histMu.Unlock()
 if rows,att,err:=g.GetFreshHistoryCandlesticks(ctx,opts,scope,"0123456789abcdef");err==nil||len(rows)!=0||att.Contract!=""||p.history!=1{t.Fatal("guard bypass or stale fallback")}
 g.histMu.Lock();g.historyUnsupportedUntil=time.Time{};g.histMu.Unlock()
 p.rows[4].Close=0
 if rows,att,err:=g.GetFreshHistoryCandlesticks(ctx,opts,scope,"0123456789abcdef");err==nil||len(rows)!=0||att.Contract!=""||p.history!=2{t.Fatal("malformed response attested")}
}

func TestFreshHistoryRejectsCrossEpochWire(t *testing.T){
 cfg,p,now:=persistentFixture(t)
 u:=&scopedWireFixture{persistentTestUpstream:p,started:make(chan int64,4),release:make(chan struct{})}
 u.epoch.Store(1)
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:u,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
 opts:=historyFixtureOpts(p,0,9,false)
 scope,ok:=g.freshHistoryScope(t.Context(),opts);if !ok{t.Fatal("scope")}
 ctx,cancel:=context.WithTimeout(t.Context(),5*time.Second);defer cancel()
 done:=make(chan error,1)
 go func(){
  rows,att,err:=g.GetFreshHistoryCandlesticks(ctx,opts,scope,"0123456789abcdef")
  if len(rows)!=0||att.Contract!=""{done<-NewHubError(500,"TEST","old epoch attested");return}
  done<-err
 }()
 select{case <-u.started:case <-ctx.Done():t.Fatal(ctx.Err())}
 u.epoch.Store(2);close(u.release)
 err:=<-done
 e,ok:=err.(*HubError);if !ok||e.Code!="CANDLE_SCOPE_CHANGED"{t.Fatal("old epoch response",err)}
 newer,ok:=g.freshHistoryScope(ctx,opts);if !ok||newer==scope{t.Fatal("epoch token unchanged")}
}


func TestFreshHistoryDoesNotShareOrdinaryOrOtherFresh(t *testing.T){
 cfg,p,now:=persistentFixture(t)
 cfg.HistoryConcurrency=3
 u:=&scopedWireFixture{persistentTestUpstream:p,started:make(chan int64,4),release:make(chan struct{})}
 u.epoch.Store(1)
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:u,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
 o:=historyFixtureOpts(p,0,9,false)
 scope,ok:=g.freshHistoryScope(t.Context(),o);if !ok{t.Fatal("scope")}
 ctx,cancel:=context.WithTimeout(t.Context(),5*time.Second);defer cancel()
 done:=make(chan error,3)
 go func(){_,_,err:=g.GetHistoryCandlesticks(ctx,o);done<-err}()
 select{case <-u.started:case <-ctx.Done():t.Fatal(ctx.Err())}
 for _,id:=range []string{"0123456789abcdef","fedcba9876543210"}{
  go func(id string){
   _,att,err:=g.GetFreshHistoryCandlesticks(ctx,o,scope,id)
   if err==nil&&att.RequestID!=id{err=NewHubError(500,"TEST","request ID mismatch")}
   done<-err
  }(id)
 }
 for i:=0;i<2;i++{select{case <-u.started:case <-ctx.Done():t.Fatal("fresh shared old observation or scheduler blocked")}}
 close(u.release)
 for i:=0;i<3;i++{if err:=<-done;err!=nil{t.Fatal(err)}}
 if u.calls.Load()!=3{t.Fatal("wrong wire count",u.calls.Load())}
}

func TestFreshHistoryCanceledRequestNotAttested(t *testing.T){
 cfg,p,now:=persistentFixture(t)
 u:=&scopedWireFixture{persistentTestUpstream:p,started:make(chan int64,4),release:make(chan struct{})}
 u.epoch.Store(1)
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:u,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
 o:=historyFixtureOpts(p,0,9,false)
 scope,ok:=g.freshHistoryScope(t.Context(),o);if !ok{t.Fatal("scope")}
 ctx,cancel:=context.WithCancel(t.Context());defer cancel()
 done:=make(chan error,1)
 go func(){
  rows,att,err:=g.GetFreshHistoryCandlesticks(ctx,o,scope,"0123456789abcdef")
  if len(rows)!=0||att.Contract!=""{done<-NewHubError(500,"TEST","canceled response attested");return}
  done<-err
 }()
 select{case <-u.started:case <-time.After(5*time.Second):t.Fatal("no dispatch")}
 cancel()
 select{case err:=<-done:if err!=context.Canceled{t.Fatal("expected cancel",err)};case <-time.After(5*time.Second):t.Fatal("cancel did not return")}
}
