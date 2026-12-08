package main

import(
	"testing"
	"time"
	"github.com/longbridge/openapi-go/quote"
)
func TestCandidateTradeBatchPreservesPositionsAndSeconds(t *testing.T){
	t1:=&quote.Trade{Price:"10",Volume:3,Timestamp:1800000000,TradeSession:quote.TradeSessionNormal}
	p:=&quote.PushTrade{Symbol:"AAPL.US",Sequence:5,Trade:[]*quote.Trade{t1,t1}}
	b,e:=candidateTradeBatch(p,time.UnixMilli(1800000000001))
	if e!=nil||len(b.Trades)!=2||b.Trades[0].EventAt!=1800000000000||b.Trades[0]!=b.Trades[1]||b.Sequence!=5||b.Trades[0].Session!="regular"{t.Fatal(b,e)}
	p.Trade[1]=nil
	if b,e=candidateTradeBatch(p,time.Now());e==nil||len(b.Trades)!=0{t.Fatal(b,e)}
}
