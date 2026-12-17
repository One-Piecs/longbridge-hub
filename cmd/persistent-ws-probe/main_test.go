package main
import (
 "encoding/json"
 "testing"
)

func capability()frame{return frame{Type:"capabilities",Protocol:"reliable-v1",SequenceScope:"connection",ConnectionID:"one",StreamEpoch:"p-1",Sequence:"1",UpstreamEpoch:1,Features:[]string{"epoch","scoped_sequence","snapshot_watermark","candle_reconcile_hint","candle_price_preview"}}}
func TestEpochBoundary(t *testing.T){
 s:=state{stats:stats{Session:"all"}}
 if err:=s.accept(capability());err!=nil{t.Fatal(err)}
 n:=frame{Type:"upstream_reconnected",ConnectionID:"one",StreamEpoch:"p-1",Sequence:"2",Epoch:2}
 if err:=s.accept(n);err!=nil{t.Fatal(err)}
 gap:=frame{Type:"gap",Reason:"transport_epoch_changed",ConnectionID:"one",StreamEpoch:"p-1",Sequence:"3",Epoch:2}
 if err:=s.accept(gap);err!=nil||!s.EpochGap{t.Fatal(err)}
 gap.Sequence="4";if s.accept(gap)==nil{t.Fatal("accepted after epoch gap")}
}
func TestNegativeControls(t *testing.T){
 s:=state{stats:stats{Session:"intraday"}}
 if err:=s.accept(capability());err!=nil{t.Fatal(err)}
 if s.accept(frame{Type:"gap",ConnectionID:"one",StreamEpoch:"p-1",Sequence:"3"})==nil{t.Fatal("sequence hole accepted")}
 b:=bar{Time:60,Timestamp:"1970-01-01T00:01:00Z",Open:10,High:11,Low:9,Close:10,Session:"Overnight"}
 if checkBar(b,"intraday")==nil{t.Fatal("RTH leak accepted")}
 if checkBar(b,"all")!=nil{t.Fatal("valid Overnight rejected")}
 b.High=8;if checkBar(b,"all")==nil{t.Fatal("bad OHLC accepted")}
}
func TestAuditVerdictRequiresActualWrites(t *testing.T){
 a:=outcome{S:stats{Snapshots:1,Pushes:1},Epoch:"p-1"}
 b:=outcome{S:stats{Snapshots:1},Epoch:"p-1"}
 var before,after health
 after.Subscriptions.CandleAuditAttempts=1
 if v:=verdict(a,b,before,after);v["stream_status"]!="PASS"||v["audit_persistence_status"]!="INCONCLUSIVE"{t.Fatal(v)}
 after.Persistence.AuditWrites=1;after.Persistence.AuditRows=19
 if v:=verdict(a,b,before,after);v["audit_persistence_status"]!="PASS"{t.Fatal(v)}
 after.Persistence.Errors=1
 if v:=verdict(a,b,before,after);v["audit_persistence_status"]!="FAIL"{t.Fatal(v)}
}


// Exercise literal wire JSON, not just Go struct literals: the previous
// probe missed nested preview and confused requested vs backing session.
func TestUnifiedWireFrames(t *testing.T){
 for _,session:=range []string{"all","intraday"}{
  t.Run(session,func(t *testing.T){
   s:=state{stats:stats{Session:session}}
   if err:=s.accept(capability());err!=nil{t.Fatal(err)}
   accept:=func(raw string)error{var f frame;if err:=json.Unmarshal([]byte(raw),&f);err!=nil{return err};return s.accept(f)}
   ack:=`{"type":"ack","connectionId":"one","streamEpoch":"p-1","sequence":"2","action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"all","effectiveSession":"all","requestedSession":"`+session+`"}`
   if err:=accept(ack);err!=nil{t.Fatal(err)}
   snap:=`{"type":"candlesticks_snapshot","connectionId":"one","streamEpoch":"p-1","sequence":"3","watermark":"3","symbol":"SOXL.US","period":"1m","session":"all","candlesticks":[{"candlestick":{"time":60,"timestamp":"1970-01-01T00:01:00Z","open":10,"high":11,"low":9,"close":10,"volume":1,"session":"Intraday"},"revision":0,"quality":"PROVISIONAL","isConfirmed":false,"finalKnown":false}]}`
   if err:=accept(snap);err!=nil{t.Fatal(err)}
   preview:=`{"type":"candle_price_preview","connectionId":"one","streamEpoch":"p-1","sequence":"4","symbol":"SOXL.US","period":"1m","preview":{"symbol":"SOXL.US","period":"1m","session":"Intraday","barTime":60,"eventTime":65,"price":10,"hasTradeActivity":false}}`
   if err:=accept(preview);err!=nil{t.Fatal(err)}
   if s.Snapshots!=1||s.Previews!=1||s.EffectiveSession!="all"{t.Fatal(s.stats)}
  })
 }
}
func TestUnifiedWireRejectsWrongWatermarkAndLeaks(t *testing.T){
 for _,tc:=range []struct{name,raw string}{
  {"wrong backing",`{"type":"candlesticks_snapshot","session":"intraday","watermark":"3","symbol":"SOXL.US","period":"1m"}`},
  {"wrong watermark",`{"type":"candlesticks_snapshot","session":"all","watermark":"2","symbol":"SOXL.US","period":"1m"}`},
  {"RTH snapshot leak",`{"type":"candlesticks_snapshot","session":"all","watermark":"3","symbol":"SOXL.US","period":"1m","candlesticks":[{"candlestick":{"time":60,"timestamp":"1970-01-01T00:01:00Z","open":10,"high":11,"low":9,"close":10,"volume":1,"session":"Overnight"},"revision":0,"quality":"PROVISIONAL","isConfirmed":false,"finalKnown":false}]}`},
  {"RTH preview leak",`{"type":"candle_price_preview","symbol":"SOXL.US","period":"1m","preview":{"symbol":"SOXL.US","period":"1m","session":"Overnight","barTime":60,"eventTime":65,"price":10,"hasTradeActivity":true}}`},
  {"flat preview",`{"type":"candle_price_preview","symbol":"SOXL.US","period":"1m","session":"Intraday","barTime":60,"eventTime":65,"price":10}`},
  {"missing trade flag",`{"type":"candle_price_preview","symbol":"SOXL.US","period":"1m","preview":{"symbol":"SOXL.US","period":"1m","session":"Intraday","barTime":60,"eventTime":65,"price":10}}`},
  {"wrong preview identity",`{"type":"candle_price_preview","symbol":"SOXL.US","period":"1m","preview":{"symbol":"SOXS.US","period":"1m","session":"Intraday","barTime":60,"eventTime":65,"price":10,"hasTradeActivity":false}}`},
 }{
  t.Run(tc.name,func(t *testing.T){
   s:=state{stats:stats{Session:"intraday"}}
   if err:=s.accept(capability());err!=nil{t.Fatal(err)}
   if err:=s.accept(frame{Type:"ack",ConnectionID:"one",StreamEpoch:"p-1",Sequence:"2",Action:"subscribe_candlesticks",Symbol:symbol,Period:"1m",Session:"all",RequestedSession:"intraday",EffectiveSession:"all"});err!=nil{t.Fatal(err)}
   var f frame;if err:=json.Unmarshal([]byte(tc.raw),&f);err!=nil{t.Fatal(err)}
   f.ConnectionID="one";f.StreamEpoch="p-1";f.Sequence="3"
   if err:=s.accept(f);err==nil{t.Fatal("invalid frame accepted")}
  })
 }
}

func TestAuditSkipDiagnosticsDistinguishAbsentFromZero(t *testing.T){
 var before,after health
 v:=verdict(outcome{},outcome{},before,after)
 if v["audit_skipped"].(map[string]any)["epoch"]!=nil{t.Fatal(v)}
 x,y:=int64(2),int64(5)
 before.Persistence.AuditSkippedEpoch=&x;after.Persistence.AuditSkippedEpoch=&y
 v=verdict(outcome{},outcome{},before,after)
 if v["audit_skipped"].(map[string]any)["epoch"]!=int64(3){t.Fatal(v)}
}


func TestInvalidPriceDiagnosticDoesNotRelaxGate(t *testing.T){
 s:=state{stats:stats{Session:"all",Snapshots:1},connection:"one",epoch:"p-1",sequence:3,ack:true}
 var f frame
 raw:=`{"type":"candlestick","connectionId":"one","streamEpoch":"p-1","sequence":"4","symbol":"SOXL.US","period":"1m","isConfirmed":false,"candlestick":{"time":60,"timestamp":"1970-01-01T00:01:00Z","open":0,"high":0,"low":0,"close":0,"volume":12,"session":"Overnight","quality":"PROVISIONAL"}}`
 if err:=json.Unmarshal([]byte(raw),&f);err!=nil{t.Fatal(err)}
 if err:=s.accept(f);err==nil{t.Fatal("invalid price accepted")}
 v:=s.Failure
 if v==nil||v.Frame!="candlestick"||v.Sequence!="4"||v.ZeroOHLC!=4||v.NonPositiveOHLC!=4||!v.VolumePositive||v.Confirmed==nil||*v.Confirmed||v.Reason!="invalid price"{t.Fatalf("missing redacted diagnostics: %+v",v)}
}
