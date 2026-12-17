package hub

import(
 "testing"
 "time"
)

func TestFreshDiagnosticsSharedOwnerWithPersistence(t *testing.T){
 cfg,p,now:=persistentFixture(t)
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
 for i:=0;i<2;i++{
  if _,err:=g.GetFreshCandlesticks(t.Context(),"SOXL.US",Period1m,10,AdjustNone,SessionAll,PriorityHigh);err!=nil{t.Fatal(err)}
 }
 got:=g.candleDiagnostics.snapshot().FreshTask
 if got.Scheduled!=2||got.Completed!=2||got.ReturnedRows!=40||got.Queue.Calls!=2||got.Execution.Calls!=2{t.Fatal(got)}
}

func TestNativeCandleHealthProjection(t *testing.T){
 u:=&LongbridgeUpstream{}
 c:=&u.candleTelemetry
 c.seedRuns.Add(1);c.seedRequestedRows.Add(1000);c.seedCount1000.Add(1)
 c.seedPull.record(time.Millisecond)
 c.latest.tokenWait.record(2*time.Millisecond)
 c.latest.sdkAttempts.Add(1);c.latest.sdk.record(3*time.Millisecond)
 got:=nativeCandleHealth(u)
 if got==nil||got.SeedRuns!=1||got.SeedRequestedRows!=1000||got.SeedCount1000!=1||got.SeedPull.TotalUs!=1000||got.Latest.TokenWait.TotalUs!=2000||got.Latest.SDK.TotalUs!=3000{t.Fatal(got)}
}
