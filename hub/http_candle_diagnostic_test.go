package hub

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"strings"
	"testing"
)

const diagnosticFixture=`{"symbol":"MUU.US","candlesticks":[{"timestamp":"1796832240","trade_session":0,"open":"13.535","high":"13.566","low":"13.530","close":"13.565","volume":"26200"}]}`

func TestHTTPCandleDiagnosticDecimalAndSession(t *testing.T){
	rows,err:=decodeHTTPCandleDiagnostic([]byte(diagnosticFixture),"MUU.US",SessionIntraday,20)
	if err!=nil||len(rows)!=1||rows[0].Close!="13.565"||rows[0].Low!="13.530"||rows[0].Volume!=26200||rows[0].Session!=TradeSessionIntraday{t.Fatalf("rows=%+v err=%v",rows,err)}
	for _,raw:=range []string{
		`{"symbol":"AAPL.US","candlesticks":[]}`,
		`{"symbol":"MUU.US","candlesticks":[{"timestamp":1,"open":"1","high":"1","low":"1","close":"1","volume":0}]}`,
		`{"symbol":"MUU.US","candlesticks":[{"timestamp":1,"trade_session":99,"open":"1","high":"1","low":"1","close":"1","volume":0}]}`,
		`{"symbol":"MUU.US","candlesticks":[{"timestamp":1,"trade_session":1,"open":"1","high":"1","low":"1","close":"1","volume":0}]}`,
		`{"symbol":"MUU.US","candlesticks":[{"timestamp":1,"trade_session":0,"open":"1","high":"0.5","low":"1","close":"1","volume":0}]}`,
	}{
		if _,err:=decodeHTTPCandleDiagnostic([]byte(raw),"MUU.US",SessionIntraday,20);err==nil{t.Fatal("invalid candle accepted")}
	}
}
type diagnosticTestUpstream struct{
	mockServerUpstream
	probes atomic.Int32
}
func(u *diagnosticTestUpstream)HTTPCandleDiagnostic(_ context.Context,symbol string,_ PeriodKey,count int,_ AdjustMode,session SessionMode)([]httpDiagnosticCandle,error){
	u.probes.Add(1)
	return decodeHTTPCandleDiagnostic([]byte(diagnosticFixture),symbol,session,count)
}
func TestHTTPCandleDiagnosticRouteIsIndependent(t *testing.T){
	up:=&diagnosticTestUpstream{}
	cfg:=makeTestConfig("secret")
	g:=NewMarketGateway(MarketGatewayOptions{Upstream:up,Config:cfg})
	defer g.Close()
	h:=NewHubServer(g,cfg).routesHandler()
	path:="/v1/kline/http-diagnostic?symbol=MUU.US&period=1m&count=20&adjust=none&session=intraday"
	for _,token:=range []string{"","secret","secret"}{
		req:=httptest.NewRequest(http.MethodGet,path,nil)
		req.Header.Set("Authorization","Bearer "+token)
		w:=httptest.NewRecorder();h.ServeHTTP(w,req)
		if token==""{if w.Code!=401{t.Fatal(w.Code)};continue}
		var payload struct{Fresh bool; Source,Transport string;Candles []httpDiagnosticCandle}
		if err:=json.Unmarshal(w.Body.Bytes(),&payload);err!=nil||w.Code!=200||!payload.Fresh||payload.Source!="upstream"||payload.Transport!="http"||len(payload.Candles)!=1{t.Fatalf("status=%d payload=%s",w.Code,w.Body.String())}
	}
	if up.probes.Load()!=2||up.candlestickCalls.Load()!=0{t.Fatal("diagnostic used cache or WS")}
}

func TestHTTPDiagnosticReportsRejectedFieldAndSafeNumbers(t *testing.T){
	for _,tc:=range []struct{from,to,reason string}{
		{`"timestamp":"1796832240"`,`"timestamp":0`,"invalid-timestamp"},
		{`"trade_session":0`,`"trade_session":99`,"unknown-session"},
		{`"trade_session":0`,`"trade_session":1`,"session-mismatch"},
		{`"volume":"26200"`,`"volume":"-1"`,"negative-volume"},
		{`"open":"13.535"`,`"open":"private-token"`,"invalid-open"},
		{`"high":"13.566"`,`"high":"13.50"`,"invalid-range"},
	}{
		raw:=strings.Replace(diagnosticFixture,tc.from,tc.to,1)
		rows,err:=decodeHTTPCandleDiagnostic([]byte(raw),"MUU.US",SessionIntraday,1000)
		if err==nil||len(rows)!=0{t.Fatalf("accepted invalid %s",tc.reason)}
		msg:=err.Error()
		if !strings.Contains(msg,"row 1/1 (index=0)")||!strings.Contains(msg,"reason="+tc.reason)||!strings.Contains(msg,"time=")||strings.Contains(msg,"private-token"){t.Fatalf("unexpected diagnostic %s",msg)}
	}
}
