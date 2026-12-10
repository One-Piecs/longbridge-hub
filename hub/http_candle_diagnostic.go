package hub

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/shopspring/decimal"
	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
)

// Diagnostic rows retain vendor decimal strings. They are deliberately not
// NormalizedCandlestick and cannot enter the live ring or chart cache.
type httpDiagnosticCandle struct {
	Time int64 `json:"time"`
	Session TradeSessionName `json:"session"`
	Open string `json:"open"`
	High string `json:"high"`
	Low string `json:"low"`
	Close string `json:"close"`
	Volume int64 `json:"volume"`
}

type httpCandleDiagnosticUpstream interface {
	HTTPCandleDiagnostic(context.Context,string,PeriodKey,int,AdjustMode,SessionMode)([]httpDiagnosticCandle,error)
}

func (u *LongbridgeUpstream) HTTPCandleDiagnostic(ctx context.Context,symbol string,period PeriodKey,count int,adjust AdjustMode,session SessionMode)([]httpDiagnosticCandle,error){
	p,ok:=periodToProto[period]
	if !ok{return nil,NewHubError(400,"INVALID_PERIOD","Unsupported candle period")}
	adj:=quotev1.AdjustType_NO_ADJUST
	if adjust==AdjustForward{adj=quotev1.AdjustType_FORWARD_ADJUST}
	u.mu.RLock()
	client,closed,limiter:=u.httpClient,u.closed,u.wireLimiter
	u.mu.RUnlock()
	if closed||client==nil{return nil,NewHubError(503,"UPSTREAM_UNAVAILABLE","Longbridge HTTP client unavailable")}
	// Share the existing wire quota with WS queries; do not bypass admission.
	if limiter!=nil{
		if err:=limiter.consumeWireToken(ctx,wireCommandGroup(quotev1.Command_QueryCandlestick));err!=nil{return nil,err}
	}
	ctx,cancel:=context.WithTimeout(ctx,wsRequestTimeout)
	defer cancel()
	// Match the numeric request fields in the official terminal HTTP client.
	body:=map[string]any{"symbol":symbol,"period":int32(p),"count":count,"adjust_type":int32(adj),"trade_session":tradeSessionProto(session)}
	var raw json.RawMessage
	err:=client.Post(ctx,"/quote/candlesticks",body,&raw)
	u.wireRequests.Add(1)
	if err!=nil{
		// Avoid exposing raw HTTP bodies, URLs, or authentication details.
		e:=MapLongbridgeError(err)
		return nil,&HubError{Status:e.Status,Code:e.Code,Message:"Longbridge HTTP candle query failed",UpstreamCode:e.UpstreamCode}
	}
	rows,err:=decodeHTTPCandleDiagnostic(raw,symbol,session,count)
	if err!=nil{return nil,NewHubError(502,"INVALID_HTTP_CANDLES",err.Error())}
	return rows,nil
}

func diagnosticScalar(raw json.RawMessage)(string,error){
	if len(raw)==0||string(raw)=="null"{return "",fmt.Errorf("missing value")}
	if raw[0]=='"'{
		var s string
		if err:=json.Unmarshal(raw,&s);err!=nil{return "",err}
		if s==""||len(s)>128{return "",fmt.Errorf("invalid scalar")}
		return s,nil
	}
	if len(raw)>128{return "",fmt.Errorf("invalid scalar")}
	return string(raw),nil
}

// Only bounded decimal/numeric fields are echoed; never include arbitrary
// vendor text, HTTP bodies, URLs or credentials in a diagnostic.
func safeDiagnosticNumber(raw json.RawMessage)string{
	s,err:=diagnosticScalar(raw)
	if err!=nil{return "<missing-or-invalid>"}
	if len(s)>40||strings.ContainsAny(s,"eE"){return "<invalid>"}
	for _,c:=range s{if !(c>='0'&&c<='9'||c=='+'||c=='-'||c=='.'){return "<invalid>"}}
	if _,err:=decimal.NewFromString(s);err!=nil{return "<invalid>"}
	return s
}

func decodeHTTPCandleDiagnostic(raw json.RawMessage,symbol string,session SessionMode,count int)([]httpDiagnosticCandle,error){
	var payload struct{
		Symbol string `json:"symbol"`
		Candles []map[string]json.RawMessage `json:"candlesticks"`
	}
	if err:=json.Unmarshal(raw,&payload);err!=nil||payload.Symbol!=symbol||payload.Candles==nil||len(payload.Candles)>count{
		return nil,fmt.Errorf("invalid HTTP candle envelope")
	}
	rows:=make([]httpDiagnosticCandle,0,len(payload.Candles))
	seen:=make(map[int64]bool,len(payload.Candles))
	for i,row:=range payload.Candles{
		fail:=func(reason string)([]httpDiagnosticCandle,error){
			return nil,fmt.Errorf("invalid HTTP candle row %d/%d (index=%d) reason=%s time=%s session=%s O=%s H=%s L=%s C=%s V=%s",i+1,len(payload.Candles),i,reason,
				safeDiagnosticNumber(row["timestamp"]),safeDiagnosticNumber(row["trade_session"]),safeDiagnosticNumber(row["open"]),safeDiagnosticNumber(row["high"]),safeDiagnosticNumber(row["low"]),safeDiagnosticNumber(row["close"]),safeDiagnosticNumber(row["volume"]))
		}
		if row==nil{return fail("null-row")}
		ts,err:=diagnosticScalar(row["timestamp"]);if err!=nil{return fail("invalid-timestamp")}
		t,err:=strconv.ParseInt(ts,10,64);if err!=nil||t<=0{return fail("invalid-timestamp")}
		if seen[t]{return fail("duplicate-timestamp")}
		seen[t]=true
		ss,err:=diagnosticScalar(row["trade_session"]);if err!=nil{return fail("invalid-session")}
		si,err:=strconv.ParseInt(ss,10,32);if err!=nil{return fail("invalid-session")}
		s:=mapProtoTradeSession(quotev1.TradeSession(si))
		if s==TradeSessionUnknown{return fail("unknown-session")}
		if session!=SessionAll&&s!=TradeSessionIntraday{return fail("session-mismatch")}
		vs,err:=diagnosticScalar(row["volume"]);if err!=nil{return fail("invalid-volume")}
		v,err:=strconv.ParseInt(vs,10,64);if err!=nil{return fail("invalid-volume")}
		if v<0{return fail("negative-volume")}
		var prices [4]string
		var values [4]decimal.Decimal
		for j,k:=range []string{"open","high","low","close"}{
			prices[j],err=diagnosticScalar(row[k]);if err!=nil{return fail("invalid-"+k)}
			// Bound exponent/length before decimal parsing, and reject non-price syntax.
			if strings.ContainsAny(prices[j],"eE")||len(prices[j])>40{return fail("invalid-"+k)}
			values[j],err=decimal.NewFromString(prices[j]);if err!=nil||!values[j].IsPositive(){return fail("invalid-"+k)}
		}
		if values[2].GreaterThan(values[0])||values[2].GreaterThan(values[3])||values[1].LessThan(values[0])||values[1].LessThan(values[3]){return fail("invalid-range")}
		rows=append(rows,httpDiagnosticCandle{Time:t,Session:s,Open:prices[0],High:prices[1],Low:prices[2],Close:prices[3],Volume:v})
	}
	return rows,nil
}

func(s *HubServer)handleHTTPCandleDiagnostic(w http.ResponseWriter,r *http.Request,headOnly bool){
	q:=r.URL.Query()
	symbol,err:=NormalizeSymbol(q.Get("symbol"));if err!=nil{s.handleRouteError(w,err);return}
	market,err:=DetectMarket(symbol);if err!=nil{s.handleRouteError(w,err);return}
	period,err:=ParsePeriod(q.Get("period"),Period1m);if err!=nil{s.handleRouteError(w,err);return}
	count,err:=ParsePositiveInt(q.Get("count"),200,1,1000,"count");if err!=nil{s.handleRouteError(w,err);return}
	adjust,err:=ParseAdjustMode(q.Get("adjust"));if err!=nil{s.handleRouteError(w,err);return}
	session,err:=ParseSessionMode(q.Get("session"),market);if err!=nil{s.handleRouteError(w,err);return}
	up,ok:=s.gateway.upstream.(httpCandleDiagnosticUpstream)
	if !ok{s.handleRouteError(w,NewHubError(501,"HTTP_CANDLE_DIAGNOSTIC_UNSUPPORTED","Upstream HTTP candle probe unavailable"));return}
	// Low priority, even if caller asks for high priority.
	rows,err:=ScheduleTyped(s.gateway.Limiter,r.Context(),PriorityLow,"candlesticks.http_diagnostic",func(ctx context.Context)([]httpDiagnosticCandle,error){
		return up.HTTPCandleDiagnostic(ctx,symbol,period,count,adjust,session)
	})
	if err!=nil{s.handleRouteError(w,err);return}
	s.writeJSON(w,http.StatusOK,map[string]any{"symbol":symbol,"period":period,"adjust":adjust,"session":session,"source":"upstream","fresh":true,"transport":"http","candles":rows},headOnly)
}
