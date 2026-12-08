package main

import(
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/longbridge/openapi-go/quote"
)
func TestTradeProbeRequiresExplicitBoundedAuthorization(t *testing.T){
	for _,args:=range [][]string{
		{},{"-symbol","AAPL.US"},{"-allow-provider","-symbol","700.HK"},{"-allow-provider","-symbol","AAPL.US","-duration","3m"},{"-allow-provider","-symbol","AAPL.US","-max-batches","257"},
	}{if _,e:=parseTradeProbe(args);e==nil{t.Fatal(args)}}
	c,e:=parseTradeProbe([]string{"-allow-provider","-symbol","AAPL.US","-max-batches","8"});if e!=nil||c.maxBatches!=8{t.Fatal(c,e)}
	p:=newTradeProbe(c)
	now:=time.UnixMilli(1800000001000)
	x:=&quote.Trade{Price:"100",Volume:3,Timestamp:1800000000,TradeSession:quote.TradeSessionNormal}
	push:=&quote.PushTrade{Symbol:"AAPL.US",Sequence:1,Trade:[]*quote.Trade{x,x}}
	p.attempt();p.observe(push,now);p.ack()
	p.observe(push,now)
	p.observe(push,now)
	push.Sequence=4;p.observe(push,now)
	y:=*x;y.TradeType="I";push.Trade=[]*quote.Trade{&y};p.observe(push,now)
	push.Sequence=2;p.observe(push,now)
	p.reconnect(true)
	p.observe(push,now)
	var out bytes.Buffer
	if e=p.write(&out);e!=nil{t.Fatal(e)}
	var v tradeProbeReport
	if e=json.Unmarshal(out.Bytes(),&v);e!=nil||v.Batches!=6||v.BeforeACK!=1||v.ExactReplays!=1||v.ConflictingSequences!=1||v.UnknownOlderSequences!=1||v.SequenceJumps!=1||v.SamePayloadOtherSequence!=2||v.EqualEntriesWithinBatch!=3||v.RegularSaleTypes["I"]!=2||!v.ReconnectObserved||v.IdentityCertified||v.CoverageCertified||v.ProductionEnabled||v.RawRetained||v.StopReason!="sdk_reconnect_observed"{t.Fatal(v,e)}
}
func TestTradeProbeStopsAtBatchLimit(t *testing.T){
	p:=newTradeProbe(tradeProbeConfig{symbol:"AAPL.US",maxBatches:1})
	p.observe(nil,time.Now())
	p.observe(nil,time.Now())
	select{case <-p.done:default:t.Fatal("not stopped")}
	if p.report.Batches!=1||p.report.StopReason!="batch_limit"{t.Fatal(p.report)}
}
