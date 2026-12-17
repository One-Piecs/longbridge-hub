package hub

import(
 "reflect"
 "testing"
 "time"
)

func observedWindowFixture(now time.Time,period PeriodKey,session SessionMode)[]NormalizedCandlestick{
 step:=persistentStep(period)
 out:=denseFixture(now.Unix()-303*step,203)
 // Explicit discontinuity between two vendor-observed record segments.
 // No calendar or empty-bucket data are derived from the missing time.
 for i:=range out{
  ts:=now.Unix()-int64(203-i)*step
  if i<103{ts-=3*86400}
  out[i].Time=ts;out[i].Timestamp=unixToISOUTC(ts)
  if session==SessionAll&&i<103{out[i].Session=TradeSessionPre}
 }
 return out
}

func TestObservedWindowNormalLatestRestartAcrossSessions(t *testing.T){
 for _,period:=range []PeriodKey{Period1m,Period5m}{
  for _,session:=range []SessionMode{SessionAll,SessionIntraday}{
   t.Run(string(period)+"/"+string(session),func(t *testing.T){
    cfg,p,now:=persistentFixture(t)
    all:=observedWindowFixture(now,period,session)
    p.rows=all[:200]
    g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
    got,err:=g.GetFreshCandlesticks(t.Context(),"SOXL.US",period,200,AdjustNone,session,PriorityHigh)
    if err!=nil||!reflect.DeepEqual(got.Candles,p.rows){g.Close();t.Fatal("fresh",err)}
    waitFreshWindow(t,g)
    if g.persistent.freshWindowWrites.Load()!=1{g.Close();t.Fatal("no window")}
    g.Close()
    p.rows=all
    g=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
    got,err=g.GetCandlesticks(t.Context(),"SOXL.US",period,200,AdjustNone,session,PriorityHigh)
    if err!=nil||!reflect.DeepEqual(got.Candles,all[3:])||len(p.counts)!=2||p.counts[1]>=200||g.persistent.windowMerges.Load()!=1{t.Fatalf("window merge counts=%v health=%+v err=%v",p.counts,g.persistent.health(),err)}
    if g.persistent.windowReusedRows.Load()!=int64(200-p.counts[1]){t.Fatal("reused-row accounting")}
    waitFreshWindow(t,g)
    if g.persistent.windowRenewals.Load()!=1{t.Fatalf("window not advanced: %+v",g.persistent.health())}
    // A fresh call still gets the whole requested page from the supplier.
    got,err=g.GetFreshCandlesticks(t.Context(),"SOXL.US",period,200,AdjustNone,session,PriorityHigh)
    if err!=nil||!reflect.DeepEqual(got.Candles,all[3:])||len(p.counts)!=3||p.counts[2]!=200{t.Fatal("fresh used merged window",err,p.counts)}
    waitFreshWindow(t,g)
   })
  }
 }
}

func TestObservedWindowRejectsConflictsAndUnprovenJoin(t *testing.T){
 old:=denseFixture(6000,200)
 tail:=denseFixture(old[185].Time,20)
 if rows,reused,ok:=mergeObservedWindow(old,tail,200,SessionAll);!ok||len(rows)!=200||reused!=180{t.Fatal("valid overlap")}
 for _,mutate:=range []func([]NormalizedCandlestick){
  func(b []NormalizedCandlestick){b[3].Close=12},
  func(b []NormalizedCandlestick){b[3].Session=TradeSessionPost},
  func(b []NormalizedCandlestick){b[3].Volume++},
  func(b []NormalizedCandlestick){v:=123.0;b[3].Turnover=&v},
  func(b []NormalizedCandlestick){b[3].Time+=60;b[3].Timestamp=unixToISOUTC(b[3].Time)},
 }{
  v:=sortCandlesCopy(tail);mutate(v)
  if _,_,ok:=mergeObservedWindow(old,v,200,SessionAll);ok{t.Fatal("conflict accepted")}
 }
 for _,v:=range [][]NormalizedCandlestick{denseFixture(old[199].Time,20),denseFixture(old[199].Time+60,20),tail[:14]}{
  if _,_,ok:=mergeObservedWindow(old,v,200,SessionAll);ok{t.Fatal("unproven join accepted")}
 }
}

func TestObservedWindowRevisionFallsBackOnce(t *testing.T){
 cfg,p,now:=persistentFixture(t);all:=observedWindowFixture(now,Period5m,SessionAll)
 p.rows=all[:200]
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
 if _,err:=g.GetFreshCandlesticks(t.Context(),"SOXL.US",Period5m,200,AdjustNone,SessionAll,PriorityHigh);err!=nil{t.Fatal(err)}
 waitFreshWindow(t,g)
 p.rows=all;p.rows[195].Close=12
 got,err:=g.GetCandlesticks(t.Context(),"SOXL.US",Period5m,200,AdjustNone,SessionAll,PriorityHigh)
 if err!=nil||!reflect.DeepEqual(got.Candles,all[3:])||len(p.counts)!=3||p.counts[1]>=200||p.counts[2]!=200||g.persistent.windowFallbacks.Load()!=1||g.persistent.windowMerges.Load()!=0{t.Fatalf("fallback counts=%v health=%+v err=%v",p.counts,g.persistent.health(),err)}
}

func TestObservedWindowTailSizing(t *testing.T){
 for _,tc:=range []struct{old,count int;elapsed int64;want int}{
  {999,1000,3,23},{950,1000,3,52},{999,1000,5000,20},{100,200,5,102},{2,200,1,0},
 }{
  if got:=windowTailCount(tc.old,tc.count,1000,1000+tc.elapsed*60,60);got!=tc.want{t.Fatalf("%+v got %d",tc,got)}
 }
}
