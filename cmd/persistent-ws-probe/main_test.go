package main
import "testing"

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
