package hub

import(
 "context"
 "testing"
 "time"
)

func TestCandleDiagnosticsBypassAndLiveTask(t *testing.T){
 cfg,p,now:=persistentFixture(t)
 cfg.PersistenceEnabled=false
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
 ctx:=t.Context()
 for i:=0;i<2;i++{
  if _,err:=g.GetCandlesticks(ctx,"SOXL.US",Period1m,10,AdjustNone,SessionAll,PriorityHigh);err!=nil{t.Fatal(err)}
 }
 if _,err:=g.GetFreshCandlesticks(ctx,"SOXL.US",Period1m,10,AdjustNone,SessionAll,PriorityHigh);err!=nil{t.Fatal(err)}
 health:=g.candleDiagnostics.snapshot()
 if health.NormalDispatch!=1||health.TTL!=1||health.L2Bypass["disabled"]!=1||health.L2Admitted!=0{t.Fatalf("route %+v",health)}
 if health.FreshDispatch!=1||health.FreshTask.Scheduled!=1||health.FreshTask.Completed!=1||health.FreshTask.ReturnedRows!=20{t.Fatalf("fresh %+v",health)}
 if health.NormalTask.Scheduled!=1||health.NormalTask.Queue.Calls!=1||health.NormalTask.Execution.Calls!=1||health.NormalTask.ReturnedRows!=10{t.Fatalf("normal %+v",health)}
}

func TestCandleErrorBuckets(t *testing.T){
 var c candleRequestCounter
 for _,err:=range []error{context.Canceled,context.DeadlineExceeded,NewHubError(503,"CANDLE_SCOPE_CHANGED","x"),NewHubError(502,"INVALID_VENDOR_CANDLES","x"),NewHubError(503,"HISTORY_QUOTA_EXCEEDED","x"),NewHubError(429,"HUB_QUEUE_FULL","x"),NewHubError(500,"X","x")}{
  c.record(10,0,false,err,time.Millisecond)
 }
 v:=c.snapshot()
 if v.Errors!=7||v.ErrorCanceled!=1||v.ErrorDeadline!=1||v.ErrorScope!=1||v.ErrorInvalidVendor!=1||v.ErrorQuota!=1||v.ErrorQueue!=1||v.ErrorOther!=1{t.Fatal(v)}
}
