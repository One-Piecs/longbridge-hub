package hub

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// Bounded, opt-in market-only diagnostic. Never store raw envelopes,
// credentials, account details, endpoints or arbitrary server errors.
type marketTraceRow struct {
	Kind string
	Symbol string
	Period PeriodKey `json:",omitempty"`
	At int64 // local Unix microseconds
	Order uint64
	Reason string `json:",omitempty"`
	EventAt int64 `json:",omitempty"` // exchange Unix seconds
	EnqueuedAt int64 `json:",omitempty"`
	RawPrice string `json:",omitempty"`
	Quote *NormalizedPushQuote `json:",omitempty"`
	Snapshot *NormalizedQuote `json:",omitempty"`
	Trade *NormalizedTrade `json:",omitempty"`
	Bar *NormalizedCandlestick `json:",omitempty"`
	Bars []NormalizedCandlestick `json:",omitempty"`
	Preview *CandlePricePreview `json:",omitempty"`
	Confirmed bool `json:",omitempty"`
	Ambiguous bool `json:",omitempty"`
	TailEventAt int64 `json:",omitempty"`
	Targets int `json:",omitempty"`
	Connection string `json:",omitempty"`
	Sequence string `json:",omitempty"`
	Dropped uint64
}
type marketTraceSink struct {
	symbol string
	period PeriodKey
	queue chan marketTraceRow
	done chan struct{}
	mu sync.RWMutex
	closed bool
	order,dropped atomic.Uint64
}
var marketTrace atomic.Pointer[marketTraceSink]

func StartMarketTrace()(func(),error){
	path,symbol:=os.Getenv("LB_HUB_TRACE_FILE"),os.Getenv("LB_HUB_TRACE_SYMBOL")
	if path==""&&symbol==""{return func(){},nil}
	if path==""||symbol==""{return nil,fmt.Errorf("set both LB_HUB_TRACE_FILE and LB_HUB_TRACE_SYMBOL")}
	symbol,err:=NormalizeSymbol(symbol);if err!=nil{return nil,fmt.Errorf("invalid trace symbol")}
	period,err:=ParsePeriod(os.Getenv("LB_HUB_TRACE_PERIOD"),Period1m);if err!=nil{return nil,fmt.Errorf("invalid trace period")}
	file,err:=os.OpenFile(path,os.O_WRONLY|os.O_CREATE|os.O_EXCL,0600);if err!=nil{return nil,fmt.Errorf("cannot create new market trace file")}
	s:=&marketTraceSink{symbol:symbol,period:period,queue:make(chan marketTraceRow,4096),done:make(chan struct{})}
	if !marketTrace.CompareAndSwap(nil,s){file.Close();return nil,fmt.Errorf("trace already active")}
	go func(){
		defer close(s.done);defer file.Close()
		enc:=json.NewEncoder(file);failed:=false
		for row:=range s.queue{
			if !failed&&enc.Encode(row)!=nil{failed=true;fmt.Fprintln(os.Stderr,"market trace write failed")}
		}
		if !failed{_ = enc.Encode(marketTraceRow{Kind:"end",Symbol:s.symbol,At:time.Now().UnixMicro(),Order:s.order.Load(),Dropped:s.dropped.Load()})}
	}()
	return func(){
		s.mu.Lock();if !s.closed{s.closed=true;close(s.queue)};s.mu.Unlock()
		<-s.done
		marketTrace.CompareAndSwap(s,nil)
	},nil
}
func traceMarketEnabled(symbol string,period PeriodKey)bool{
	s:=marketTrace.Load();return s!=nil&&symbol==s.symbol&&(period==""||period==s.period)
}
func traceMarket(row marketTraceRow){
	s:=marketTrace.Load()
	if s==nil||row.Symbol!=s.symbol||(row.Period!=""&&row.Period!=s.period){return}
	s.mu.RLock();defer s.mu.RUnlock()
	if s.closed{return}
	row.Order=s.order.Add(1)
	if row.Order>100000{s.dropped.Add(1);return}
	if row.At==0{row.At=time.Now().UnixMicro()}
	row.Dropped=s.dropped.Load()
	select{case s.queue<-row:default:s.dropped.Add(1)}
}
func traceMarketWire(stage string,data []byte,reason string){
	if marketTrace.Load()==nil{return}
	var v struct{
		Type string `json:"type"`
		Symbol string `json:"symbol"`
		Period PeriodKey `json:"period"`
		Sequence string `json:"sequence"`
		Connection string `json:"connectionId"`
		Quote NormalizedPushQuote `json:"data"`
		Bar NormalizedCandlestick `json:"candlestick"`
		Preview CandlePricePreview `json:"preview"`
		Confirmed bool `json:"isConfirmed"`
	}
	if json.Unmarshal(data,&v)!=nil||!traceMarketEnabled(v.Symbol,v.Period){return}
	r:=marketTraceRow{Kind:stage+"_"+v.Type,Symbol:v.Symbol,Period:v.Period,Reason:reason,Sequence:v.Sequence}
	if v.Connection!=""{sum:=sha256.Sum256([]byte(v.Connection));r.Connection=hex.EncodeToString(sum[:8])}
	switch v.Type{
	case "quote":r.Quote=&v.Quote;r.EventAt=v.Quote.Time
	case "quote_snapshot":
		var snap struct{Data NormalizedQuote `json:"data"`}
		if json.Unmarshal(data,&snap)!=nil{return};r.Snapshot=&snap.Data
	case "candlestick":r.Bar=&v.Bar;r.Confirmed=v.Confirmed
	case "candle_price_preview":r.Preview=&v.Preview;r.EventAt=v.Preview.EventTime
	case "candlesticks_snapshot": // seed recorded separately
	default:return
	}
	traceMarket(r)
}
