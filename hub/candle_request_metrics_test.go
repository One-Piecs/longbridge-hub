package hub

import(
 "encoding/json"
 "net/http"
 "net/http/httptest"
 "testing"
 "time"
)

func TestTransparentRequestMetricsHTTP(t *testing.T){
 cfg,p,now:=persistentFixture(t);p.respectCursor=true
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:&transparentHTTPUpstream{p},Config:cfg,Now:func()time.Time{return now}});defer g.Close()
 h:=NewHubServer(g,cfg).routesHandler()
 for _,path:=range []string{
  "/v1/kline?symbol=SOXL.US&period=1m&adjust=none&session=all&count=10",
  "/v1/kline?symbol=SOXL.US&period=1m&adjust=none&session=all&count=10&fresh=1",
 }{
  w:=httptest.NewRecorder();h.ServeHTTP(w,httptest.NewRequest(http.MethodGet,path,nil))
  if w.Code!=200{t.Fatal(w.Code,w.Body.String())}
 }
 o:=historyFixtureOpts(p,0,9,false)
 for _,strict:=range []bool{false,true,true}{
  if status,_:=transparentHistoryHTTP(t,g,cfg,o,strict);status!=200{t.Fatal(status)}
 }
 g.histMu.Lock();g.historyUnsupportedUntil=now.Add(time.Hour);g.histMu.Unlock()
 if status,_:=transparentHistoryHTTP(t,g,cfg,o,false);status!=503{t.Fatal(status)}
 // Rejected input is not a dispatched gateway call.
 w:=httptest.NewRecorder();h.ServeHTTP(w,httptest.NewRequest(http.MethodGet,"/v1/kline?symbol=SOXL.US&count=0",nil))
 if w.Code!=400{t.Fatal(w.Code,w.Body.String())}
 w=httptest.NewRecorder();h.ServeHTTP(w,httptest.NewRequest(http.MethodGet,"/health",nil))
 if w.Code!=200{t.Fatal(w.Code,w.Body.String())}
 var health GatewayHealth
 if err:=json.Unmarshal(w.Body.Bytes(),&health);err!=nil{t.Fatal(err)}
 m:=health.CandleRequests
 for _,v:=range []CandleRequestStats{m.NormalLatest,m.FreshLatest}{
  if v.Requests!=1||v.RequestedRows!=10||v.ReturnedRows!=10||v.CountLE20!=1||v.Errors!=0{t.Fatal("latest metrics",v)}
 }
 if m.LegacyHistory.Requests!=2||m.LegacyHistory.RequestedRows!=20||m.LegacyHistory.ReturnedRows!=10||m.LegacyHistory.Errors!=1||m.LegacyHistory.CountLE20!=2{t.Fatal("legacy metrics",m.LegacyHistory)}
 if m.StrictHistory.Requests!=2||m.StrictHistory.RequestedRows!=20||m.StrictHistory.ReturnedRows!=20||m.StrictHistory.Errors!=0{t.Fatal("strict metrics",m.StrictHistory)}
}
