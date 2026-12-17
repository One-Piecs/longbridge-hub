package hub

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/shopspring/decimal"
	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
)

// Diagnostic only. Neither raw invalid data nor reconstructed bars can leave
// this path as NormalizedCandlestick or establish cache coverage.
type rawReconstructionUpstream interface {
	rawHistoryCandlesByOffset(context.Context,string,PeriodKey,AdjustMode,bool,string,int,SessionMode)([]*quotev1.Candlestick,error)
}

type reconstructionRow struct{
	at int64
	o,h,l,c,t decimal.Decimal
	v int64
	turnoverKnown bool
}

func reconDecimal(s string,positive bool)(decimal.Decimal,error){
	if len(s)==0||len(s)>40||strings.ContainsAny(s,"eE"){
		return decimal.Zero,fmt.Errorf("invalid decimal")
	}
	v,err:=decimal.NewFromString(s)
	if err!=nil || v.IsNegative() || (positive&&!v.IsPositive()){return decimal.Zero,fmt.Errorf("invalid decimal")}
	return v,nil
}

func reconRow(raw *quotev1.Candlestick)(reconstructionRow,error){
	var b reconstructionRow
	if raw==nil||raw.GetTimestamp()<=0||raw.GetVolume()<0||mapProtoTradeSession(raw.GetTradeSession())!=TradeSessionIntraday{
		return b,fmt.Errorf("invalid RTH identity")
	}
	b.at,b.v=raw.GetTimestamp(),raw.GetVolume()
	var err error
	for _,f:=range []struct{dst *decimal.Decimal;src string}{{&b.o,raw.GetOpen()},{&b.h,raw.GetHigh()},{&b.l,raw.GetLow()},{&b.c,raw.GetClose()}}{
		if *f.dst,err=reconDecimal(f.src,true);err!=nil{return b,err}
	}
	if raw.GetTurnover()!=""{
		if b.t,err=reconDecimal(raw.GetTurnover(),false);err!=nil{return b,err}
		b.turnoverKnown=true
	}
	return b,nil
}

func (b reconstructionRow) validOHLC()bool{
	return !b.l.GreaterThan(b.o)&&!b.l.GreaterThan(b.c)&&!b.h.LessThan(b.o)&&!b.h.LessThan(b.c)
}

type reconstructionComparison struct{
	OpenEqual bool `json:"openEqual"`
	LowEqual bool `json:"lowEqual"`
	CloseEqual bool `json:"closeEqual"`
	VolumeEqual bool `json:"volumeEqual"`
	TurnoverComparable bool `json:"turnoverComparable"`
	TurnoverEqual bool `json:"turnoverEqual"`
	HighEqual bool `json:"highEqual"`
	NativeHighBelowBody bool `json:"nativeHighBelowBody"`
	NativeLowValid bool `json:"nativeLowValid"`
}
type reconstructionDiagnostic struct{
	Time int64 `json:"time"`
	MinuteCount int `json:"minuteCount"`
	NativeValid bool `json:"nativeValid"`
	Comparison reconstructionComparison `json:"comparison"`
	NativeHighBelowOpen bool `json:"nativeHighBelowOpen"`
	NativeHighBelowClose bool `json:"nativeHighBelowClose"`
	CandidateOnly bool `json:"candidateOnly"`
	Verdict string `json:"verdict"`
}

func compareNative5m(at int64,native,minutes []*quotev1.Candlestick)(reconstructionDiagnostic,error){
	out:=reconstructionDiagnostic{Time:at,MinuteCount:len(minutes)}
	if len(native)!=1||len(minutes)!=5{return out,fmt.Errorf("exact 1 native and 5 minute rows required")}
	n,err:=reconRow(native[0])
	if err!=nil||n.at!=at{return out,fmt.Errorf("native RTH identity or decimal invalid")}
	bars:=make([]reconstructionRow,0,5)
	for _,r:=range minutes{
		b,e:=reconRow(r)
		if e!=nil||!b.validOHLC(){return out,fmt.Errorf("invalid constituent minute")}
		bars=append(bars,b)
	}
	sort.Slice(bars,func(i,j int)bool{return bars[i].at<bars[j].at})
	a:=bars[0]
	a.v=0;a.t=decimal.Zero;a.turnoverKnown=true
	for i,b:=range bars{
		if b.at!=at+int64(i)*60{return out,fmt.Errorf("missing or duplicate constituent minute")}
		if b.v>math.MaxInt64-a.v{return out,fmt.Errorf("volume overflow")}
		a.v+=b.v
		a.t=a.t.Add(b.t)
		a.turnoverKnown=a.turnoverKnown&&b.turnoverKnown
		if b.h.GreaterThan(a.h){a.h=b.h}
		if b.l.LessThan(a.l){a.l=b.l}
		a.c=b.c
	}
	out.NativeValid=n.validOHLC()
	out.NativeHighBelowOpen=n.h.LessThan(n.o)
	out.NativeHighBelowClose=n.h.LessThan(n.c)
	c:=reconstructionComparison{
		OpenEqual:n.o.Equal(a.o),LowEqual:n.l.Equal(a.l),CloseEqual:n.c.Equal(a.c),VolumeEqual:n.v==a.v,
		TurnoverComparable:n.turnoverKnown&&a.turnoverKnown,
		HighEqual:n.h.Equal(a.h),NativeHighBelowBody:out.NativeHighBelowOpen||out.NativeHighBelowClose,
		NativeLowValid:!n.l.GreaterThan(n.o)&&!n.l.GreaterThan(n.c),
	}
	c.TurnoverEqual=c.TurnoverComparable&&n.t.Equal(a.t)
	out.Comparison=c
	out.CandidateOnly=c.NativeHighBelowBody&&c.NativeLowValid&&c.OpenEqual&&c.LowEqual&&c.CloseEqual&&c.VolumeEqual&&c.TurnoverEqual&&a.h.GreaterThan(n.h)
	out.Verdict="DIVERGENT_OR_INSUFFICIENT"
	if out.NativeValid{out.Verdict="NATIVE_VALID"}else if out.CandidateOnly{out.Verdict="HIGH_ONLY_RECONSTRUCTION_CANDIDATE"}
	return out,nil
}

func(g *MarketGateway) reconstructionWire(ctx context.Context,u rawReconstructionUpstream,symbol string,period PeriodKey,forward bool,datetime string,count int)([]*quotev1.Candlestick,error){
	g.histMu.Lock()
	blocked:=g.historyUnsupportedUntil.After(g.now())
	g.histMu.Unlock()
	if blocked{return nil,NewUpstreamHubError(503,"HISTORY_QUOTA_EXCEEDED","Longbridge historical candlestick quota unavailable (cached 301607 guard)",301607)}
	rows,err:=ScheduleTyped(g.Limiter,ctx,PriorityLow,"history_candlesticks",func(inner context.Context)([]*quotev1.Candlestick,error){
		return u.rawHistoryCandlesByOffset(inner,symbol,period,AdjustNone,forward,datetime,count,SessionAll)
	})
	if e,ok:=errors.AsType[*HubError](err);ok&&e.IsLimitZeroQuotaExceeded(){
		g.histMu.Lock()
		g.historyUnsupportedUntil=g.now().Add(historyUnsupportedTTL)
		g.histMu.Unlock()
	}
	return rows,err
}

// Fixed two-request read-only diagnostic for closed US RTH 5m intervals.
// No raw prices returned, no chart fallback, no L1/L2 writes, no retries.
func(s *HubServer)handleReconstructionDiagnostic(w http.ResponseWriter,r *http.Request,headOnly bool){
	g:=s.gateway
	q:=r.URL.Query()
	if !g.config.PersistenceEnabled{
		s.handleRouteError(w,NewHubError(503,"RECONSTRUCTION_DIAGNOSTIC_DISABLED","Dedicated persistence test instance required"));return
	}
	symbol,err:=NormalizeSymbol(q.Get("symbol"))
	if err!=nil{s.handleRouteError(w,err);return}
	datetime:=q.Get("datetime")
	at,e:=time.ParseInLocation("2006-01-02T15:04:05",datetime,tzNewYork)
	minute:=at.Hour()*60+at.Minute()
	if MustDetectMarket(symbol)!=MarketUS||e!=nil||at.Format("2006-01-02T15:04:05")!=datetime||at.Second()!=0||at.Minute()%5!=0||minute<570||minute>955||at.Weekday()==time.Saturday||at.Weekday()==time.Sunday||at.Add(5*time.Minute+15*time.Second).After(g.now()){
		s.handleRouteError(w,NewHubError(400,"INVALID_RECONSTRUCTION_ANCHOR","Closed US RTH 5m anchor required in market-local YYYY-MM-DDTHH:MM:00"));return
	}
	if !g.HistoryCursorContract(datetime).Verified(){
		s.handleRouteError(w,NewHubError(503,"HISTORY_CONTRACT_UNAVAILABLE","Verified history cursor required"));return
	}
	up,ok:=g.upstream.(rawReconstructionUpstream)
	if !ok{s.handleRouteError(w,NewHubError(501,"RECONSTRUCTION_DIAGNOSTIC_UNSUPPORTED","Raw vendor diagnostic unavailable"));return}
	native,err:=g.reconstructionWire(r.Context(),up,symbol,Period5m,false,datetime,1)
	if err!=nil{s.handleRouteError(w,err);return}
	if len(native)!=1||native[0]==nil||native[0].GetTimestamp()!=at.Unix(){
		s.handleRouteError(w,NewHubError(502,"RECONSTRUCTION_IDENTITY_MISMATCH","Native exact anchor unavailable"));return
	}
	minutes,err:=g.reconstructionWire(r.Context(),up,symbol,Period1m,true,datetime,5)
	if err!=nil{s.handleRouteError(w,err);return}
	result,err:=compareNative5m(at.Unix(),native,minutes)
	if err!=nil{s.handleRouteError(w,NewHubError(502,"RECONSTRUCTION_EVIDENCE_INVALID",err.Error()));return}
	s.writeJSON(w,http.StatusOK,map[string]any{"symbol":symbol,"period":"5m","adjust":"none","session":"all","diagnosticOnly":true,"result":result},headOnly)
}
