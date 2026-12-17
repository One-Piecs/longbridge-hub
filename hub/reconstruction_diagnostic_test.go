package hub

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
)

func reconstructionFixture(at int64)([]*quotev1.Candlestick,[]*quotev1.Candlestick){
	minutes:=make([]*quotev1.Candlestick,5)
	for i:=range minutes{
		minutes[i]=&quotev1.Candlestick{Timestamp:at+int64(i)*60,TradeSession:quotev1.TradeSession_NORMAL_TRADE,Open:"10.10",High:"10.20",Low:"9.90",Close:"10.00",Volume:100,Turnover:"1000.01"}
	}
	native:=[]*quotev1.Candlestick{{Timestamp:at,TradeSession:quotev1.TradeSession_NORMAL_TRADE,Open:"10.1",High:"10.05",Low:"9.9",Close:"10",Volume:500,Turnover:"5000.05"}}
	return native,minutes
}
func TestReconstructionHighOnlyEvidence(t *testing.T){
	for _,tc:=range []struct{name string;change func([]*quotev1.Candlestick,[]*quotev1.Candlestick);candidate bool;invalid bool}{
		{"exact decimal candidate",func(n,m []*quotev1.Candlestick){},true,false},
		{"native revised",func(n,m []*quotev1.Candlestick){n[0].High="10.2"},false,false},
		{"open differs",func(n,m []*quotev1.Candlestick){n[0].Open="10.11"},false,false},
		{"volume differs",func(n,m []*quotev1.Candlestick){n[0].Volume++},false,false},
		{"turnover differs",func(n,m []*quotev1.Candlestick){n[0].Turnover="5000.06"},false,false},
		{"missing turnover",func(n,m []*quotev1.Candlestick){m[0].Turnover=""},false,false},
		{"duplicate",func(n,m []*quotev1.Candlestick){m[4].Timestamp=m[3].Timestamp},false,true},
		{"wrong session",func(n,m []*quotev1.Candlestick){m[0].TradeSession=quotev1.TradeSession_PRE_TRADE},false,true},
		{"bad constituent",func(n,m []*quotev1.Candlestick){m[0].High="10.01"},false,true},
		{"wrong native anchor",func(n,m []*quotev1.Candlestick){n[0].Timestamp++},false,true},
		{"overflow",func(n,m []*quotev1.Candlestick){m[0].Volume=9223372036854775807},false,true},
	}{
		t.Run(tc.name,func(t *testing.T){
			n,m:=reconstructionFixture(6000);tc.change(n,m)
			got,err:=compareNative5m(6000,n,m)
			if (err!=nil)!=tc.invalid||got.CandidateOnly!=tc.candidate{t.Fatalf("got %+v err=%v",got,err)}
		})
	}
	n,m:=reconstructionFixture(6000)
	if _,err:=checkedVendorCandlesticks(n,SessionAll,Period5m);err==nil{t.Fatal("normal path accepted invalid raw page")}
	if _,err:=compareNative5m(6000,n,m[:4]);err==nil{t.Fatal("short page accepted")}
}
type reconstructionTestUpstream struct{
	mockServerUpstream
	calls int
	quotaMessage string
}
func(u *reconstructionTestUpstream)rawHistoryCandlesByOffset(_ context.Context,symbol string,p PeriodKey,a AdjustMode,forward bool,datetime string,count int,s SessionMode)([]*quotev1.Candlestick,error){
	u.calls++
	if u.quotaMessage!=""{return nil,NewUpstreamHubError(503,"HISTORY_QUOTA_EXCEEDED",u.quotaMessage,301607)}
	if symbol!="SOXL.US"||a!=AdjustNone||s!=SessionAll{return nil,fmt.Errorf("wrong scope")}
	at,err:=time.ParseInLocation("2006-01-02T15:04:05",datetime,tzNewYork)
	if err!=nil{return nil,err}
	n,m:=reconstructionFixture(at.Unix())
	if p==Period5m&&!forward&&count==1{return n,nil}
	if p==Period1m&&forward&&count==5{return m,nil}
	return nil,fmt.Errorf("wrong request")
}
func TestReconstructionDiagnosticIsolated(t *testing.T){
	cfg,_,now:=persistentFixture(t)
	cfg.APIToken="secret"
	u:=&reconstructionTestUpstream{}
	g:=NewMarketGateway(MarketGatewayOptions{Upstream:u,Config:cfg,Now:func()time.Time{return now}})
	defer g.Close()
	h:=NewHubServer(g,cfg).routesHandler()
	path:="/v1/kline/reconstruction-diagnostic?symbol=SOXL.US&datetime=2026-12-14T09:30:00"
	get:=func(path,token string)*httptest.ResponseRecorder{
		req:=httptest.NewRequest(http.MethodGet,path,nil)
		req.Header.Set("Authorization","Bearer "+token)
		w:=httptest.NewRecorder();h.ServeHTTP(w,req);return w
	}
	if w:=get(path,"");w.Code!=401||u.calls!=0{t.Fatalf("unauthorized %d calls=%d",w.Code,u.calls)}
	if w:=get(path+"1","secret");w.Code!=400||u.calls!=0{t.Fatalf("bad anchor %d calls=%d",w.Code,u.calls)}
	w:=get(path,"secret")
	var payload struct{DiagnosticOnly bool;Result reconstructionDiagnostic}
	if err:=json.Unmarshal(w.Body.Bytes(),&payload);err!=nil||w.Code!=200||!payload.DiagnosticOnly||!payload.Result.CandidateOnly||u.calls!=2{t.Fatalf("status %d calls %d payload %s",w.Code,u.calls,w.Body.String())}
	if g.persistent.hits.Load()!=0||g.persistent.pageWrites.Load()!=0||g.persistent.auditWrites.Load()!=0{t.Fatal("diagnostic touched cache counters")}
	// A generic 301607 must not arm the six-hour limit:0 guard.
	u.quotaMessage="history quota unavailable"
	if w:=get(path,"secret");w.Code!=503||u.calls!=3{t.Fatalf("generic quota %d calls %d",w.Code,u.calls)}
	u.quotaMessage=""
	if w:=get(path,"secret");w.Code!=200||u.calls!=5{t.Fatalf("generic quota incorrectly blocked recovery: %d calls %d",w.Code,u.calls)}
	// Match the actual vendor limit:0 signature used by the legacy guard.
	u.quotaMessage="history quota exceeded, limit:0"
	if w:=get(path,"secret");w.Code!=503||u.calls!=6{t.Fatalf("zero quota %d calls %d",w.Code,u.calls)}
	if w:=get(path,"secret");w.Code!=503||u.calls!=6{t.Fatalf("guard %d calls %d",w.Code,u.calls)}
}
