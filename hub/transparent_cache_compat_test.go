package hub

import (
 "context"
 "encoding/json"
 "net/http"
 "net/http/httptest"
 "net/url"
 "reflect"
 "strconv"
 "strings"
 "testing"
 "time"
)

type transparentHTTPUpstream struct{ *persistentTestUpstream }
func(u *transparentHTTPUpstream)HistoryCandlesticksByOffset(ctx context.Context,symbol string,period PeriodKey,adjust AdjustMode,forward bool,datetime string,count int,session SessionMode)([]NormalizedCandlestick,error){
 // Match the native adapter's market-local minute transport, after HTTP
 // validation. The shared direct-gateway mock accepts minute text only.
 datetime=strings.ReplaceAll(datetime,"T"," ")
 if len(datetime)==19{datetime=datetime[:16]}
 return u.persistentTestUpstream.HistoryCandlesticksByOffset(ctx,symbol,period,adjust,forward,datetime,count,session)
}

type transparentHistoryResponse struct{
 Candles []NormalizedCandlestick `json:"candles"`
 Contract string `json:"contract"`
 Coalesced bool `json:"coalesced"`
}

func transparentHistoryHTTP(t *testing.T,g *MarketGateway,cfg HubConfig,o HistoryKlineOptions,strict bool)(int,transparentHistoryResponse){
 t.Helper()
 // Literal existing OpenBar HTTP shape; only the already-supported strict
 // collector opts in. No fresh scope, nonce, new endpoint or client changes.
 datetime:=strings.ReplaceAll(o.Datetime," ","T")
 if len(datetime)==16{datetime+=":00"}
 q:=url.Values{"symbol":{o.Symbol},"period":{string(o.Period)},"adjust":{string(o.Adjust)},"session":{string(o.Session)},"mode":{"offset"},"forward":{"false"},"datetime":{datetime},"count":{strconv.Itoa(o.Count)}}
 if strict{q.Set("contract","strict-v1")}
 req:=httptest.NewRequest(http.MethodGet,"/v1/kline/history?"+q.Encode(),nil)
 if cfg.APIToken!=""{req.Header.Set("Authorization","Bearer "+cfg.APIToken)}
 rec:=httptest.NewRecorder();NewHubServer(g,cfg).routesHandler().ServeHTTP(rec,req)
 var result transparentHistoryResponse
 if rec.Code==200{
  if err:=json.Unmarshal(rec.Body.Bytes(),&result);err!=nil{t.Fatal(err)}
  var fields map[string]json.RawMessage
  if err:=json.Unmarshal(rec.Body.Bytes(),&fields);err!=nil{t.Fatal(err)}
  if fields["fresh"]!=nil||fields["observation"]!=nil||fields["seed"]!=nil{t.Fatal("legacy response shape changed")}
  if strict!=(result.Contract=="strict-v1"){t.Fatal("contract echo changed")}
 }
 if rec.Code!=200{t.Logf("history HTTP %d: %s",rec.Code,rec.Body.String())}
 return rec.Code,result
}

func TestTransparentLegacyHistoryUsesVendorEvenWithCompleteCache(t *testing.T){
 for _,period:=range []PeriodKey{Period1m,Period5m}{
  for _,session:=range []SessionMode{SessionAll,SessionIntraday}{
   t.Run(string(period)+"/"+string(session),func(t *testing.T){
    cfg,p,now:=persistentFixture(t);p.respectCursor=true
    // A 5m manifest uses native timestamps, not a synthetic 1m series.
    if period==Period5m{
     start:=now.Add(-3*time.Hour).Unix()
     p.rows=denseFixture(start,20)
     for i:=range p.rows{p.rows[i].Time=start+int64(i)*300;p.rows[i].Timestamp=unixToISOUTC(p.rows[i].Time)}
    }
    o:=historyFixtureOpts(p,0,9,false);o.Period=period;o.Session=session
    g:=NewMarketGateway(MarketGatewayOptions{Upstream:&transparentHTTPUpstream{p},Config:cfg,Now:func()time.Time{return now}});defer g.Close()
    call:=func(strict bool)(int,transparentHistoryResponse){return transparentHistoryHTTP(t,g,cfg,o,strict)}
    if status,_:=call(true);status!=200||p.history!=1{t.Fatal("cold seed",status,p.history)}
    if status,_:=call(true);status!=200||p.history!=1{t.Fatal("strict cache did not hit",status,p.history)}
    p.rows[4].Close=12
    status,legacy:=call(false)
    if status!=200||p.history!=2||len(legacy.Candles)!=10||legacy.Candles[4].Close!=12{t.Fatal("legacy response used old cached rows",status,p.history,legacy)}
    status,cached:=call(true)
    if status!=200||p.history!=2||!reflect.DeepEqual(legacy.Candles,cached.Candles){t.Fatal("legacy observation did not update trusted cache",status,p.history)}
    g.histMu.Lock();g.historyUnsupportedUntil=now.Add(time.Hour);g.histMu.Unlock()
    if status,_=call(false);status!=503||p.history!=2{t.Fatal("legacy stale fallback bypassed quota guard",status,p.history)}
    if status,_=call(true);status!=200||p.history!=2{t.Fatal("strict verified cache unavailable during quota guard",status,p.history)}
   })
  }
 }
}

func TestTransparentLegacyHistoryNeverFillsFromCachedPrefix(t *testing.T){
 cfg,p,now:=persistentFixture(t);p.respectCursor=true
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:&transparentHTTPUpstream{p},Config:cfg,Now:func()time.Time{return now}});defer g.Close()
 for _,span:=range [][2]int{{0,9},{15,24}}{
  o:=historyFixtureOpts(p,span[0],span[1],false)
  if status,_:=transparentHistoryHTTP(t,g,cfg,o,true);status!=200{t.Fatal(status)}
 }
 o:=historyFixtureOpts(p,0,24,false)
 p.rows[4].Close=12
 status,got:=transparentHistoryHTTP(t,g,cfg,o,false)
 if status!=200||len(got.Candles)!=25||got.Candles[4].Close!=12||p.history!=3||p.historyCounts[2]!=25||g.persistent.gapFills.Load()!=0{t.Fatal("legacy history merged old cached prefix",status,p.historyCounts)}
}

func TestTransparentLegacyAndCacheHistoryDoNotCoalesce(t *testing.T){
 cfg,p,now:=persistentFixture(t);cfg.HistoryConcurrency=2
 u:=&scopedWireFixture{persistentTestUpstream:p,started:make(chan int64,4),release:make(chan struct{})};u.epoch.Store(1)
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:u,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
 o:=historyFixtureOpts(p,0,9,false)
 ctx,cancel:=context.WithTimeout(t.Context(),5*time.Second);defer cancel()
 done:=make(chan error,2)
 for _,cache:=range []bool{true,false}{
  go func(cache bool){_,_,err:=g.getHistoryCandlesticks(ctx,o,cache);done<-err}(cache)
  select{case <-u.started:case <-ctx.Done():t.Fatal("different policies joined same task or scheduler blocked")}
 }
 close(u.release)
 for i:=0;i<2;i++{if err:=<-done;err!=nil{t.Fatal(err)}}
 if u.calls.Load()!=2{t.Fatal("wrong number of vendor calls")}
}

func TestTransparentDisabledHistoryAndLatestFreshContract(t *testing.T){
 cfg,p,now:=persistentFixture(t);cfg.PersistenceEnabled=false;p.respectCursor=true
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:&transparentHTTPUpstream{p},Config:cfg,Now:func()time.Time{return now}});defer g.Close()
 o:=historyFixtureOpts(p,0,9,false)
 status,first:=transparentHistoryHTTP(t,g,cfg,o,false)
 if status!=200||p.history!=1{t.Fatal(status,p.history)}
 status,second:=transparentHistoryHTTP(t,g,cfg,o,false)
 if status!=200||p.history!=2||!reflect.DeepEqual(first,second){t.Fatal("disabled path changed",status,p.history)}
 handler:=NewHubServer(g,cfg).routesHandler()
 for _,fresh:=range []bool{false,true}{
  path:="/v1/kline?symbol=SOXL.US&period=1m&adjust=none&session=all&count=10"
  if fresh{path+="&fresh=1"}
  rec:=httptest.NewRecorder();handler.ServeHTTP(rec,httptest.NewRequest(http.MethodGet,path,nil))
  var result struct{Fresh bool;Source string;Candles []NormalizedCandlestick}
  if err:=json.Unmarshal(rec.Body.Bytes(),&result);rec.Code!=200||err!=nil||result.Fresh!=fresh||result.Source!="upstream"||len(result.Candles)!=10{t.Fatal("latest contract",rec.Code,err,result)}
 }
 if len(p.counts)!=2||p.counts[0]!=10||p.counts[1]!=candleAuditPage{t.Fatal("fresh latest did not perform independent vendor query",p.counts)}
}
