package hub

import(
 "reflect"
 "testing"
 "time"

 "github.com/One-Piecs/longbridge-hub/v2/hub/persistence"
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
 for _,period:=range []PeriodKey{Period1m,Period2m,Period3m,Period5m,Period10m,Period15m,Period20m,Period30m,Period45m,Period1h,Period2h,Period3h,Period4h}{
  for _,session:=range []SessionMode{SessionAll,SessionIntraday}{
   t.Run(string(period)+"/"+string(session),func(t *testing.T){
    if !persistentObservedWindowPeriod(period)||persistentStep(period)<=0{t.Fatal("fixed native period not admitted",period)}
    cfg,p,now:=persistentFixture(t)
    all:=observedWindowFixture(now,period,session)
    p.rows=all[:200]
    g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
    got,err:=g.GetFreshCandlesticks(t.Context(),"SOXL.US",period,200,AdjustNone,session,PriorityHigh)
    if err!=nil||!reflect.DeepEqual(got.Candles,p.rows){g.Close();t.Fatal("fresh",err)}
    waitFreshWindow(t,g)
    if g.persistent.freshWindowWrites.Load()!=1{g.Close();t.Fatal("no window")}
    verified:=now.Unix()
    g.Close()
    // Distinguish a rolling reconstruction from a new evidence age.
    now=now.Add(time.Second)
    p.rows=all
    g=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
    got,err=g.GetCandlesticks(t.Context(),"SOXL.US",period,200,AdjustNone,session,PriorityHigh)
    if err!=nil||!reflect.DeepEqual(got.Candles,all[3:])||len(p.counts)!=2||p.counts[1]>=200||g.persistent.windowMerges.Load()!=1{t.Fatalf("window merge counts=%v health=%+v err=%v",p.counts,g.persistent.health(),err)}
    if g.persistent.windowReusedRows.Load()!=int64(200-p.counts[1]){t.Fatal("reused-row accounting")}
    waitFreshWindow(t,g)
    if g.persistent.windowRenewals.Load()!=1{t.Fatalf("window not advanced: %+v",g.persistent.health())}
    key,_,ok:=g.cachedPersistentKey(t.Context(),"SOXL.US",period,AdjustNone,session)
    if !ok{t.Fatal("missing scope")}
    disk,age,ok,err:=g.persistent.store.ReadPageWithAge(t.Context(),key,persistence.LatestObservedWindow,verified,now.Unix())
    if err!=nil||!ok||age!=verified||!reflect.DeepEqual(fromDisk(disk),all[3:202]){t.Fatal("rolling manifest or evidence age changed",age,ok,len(disk),err)}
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
 for _,period:=range []PeriodKey{Period1m,Period2m,Period3m,Period5m,Period10m,Period15m,Period20m,Period30m,Period45m,Period1h,Period2h,Period3h,Period4h}{
  t.Run(string(period),func(t *testing.T){
   cfg,p,now:=persistentFixture(t);all:=observedWindowFixture(now,period,SessionAll)
   p.rows=all[:200]
   g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
   if _,err:=g.GetFreshCandlesticks(t.Context(),"SOXL.US",period,200,AdjustNone,SessionAll,PriorityHigh);err!=nil{t.Fatal(err)}
   waitFreshWindow(t,g)
   p.rows=all;p.rows[195].Close=12
   got,err:=g.GetCandlesticks(t.Context(),"SOXL.US",period,200,AdjustNone,SessionAll,PriorityHigh)
   if err!=nil||!reflect.DeepEqual(got.Candles,all[3:])||len(p.counts)!=3||p.counts[1]>=200||p.counts[2]!=200||g.persistent.windowFallbacks.Load()!=1||g.persistent.windowMerges.Load()!=0{t.Fatalf("fallback counts=%v health=%+v err=%v",p.counts,g.persistent.health(),err)}
  })
 }
}

func TestObservedWindowTailSizing(t *testing.T){
 for _,tc:=range []struct{old,count int;elapsed int64;want int}{
  {999,1000,3,23},{950,1000,3,52},{999,1000,5000,20},{100,200,5,102},{2,200,1,0},
 }{
  if got:=windowTailCount(tc.old,tc.count,1000,1000+tc.elapsed*60,60);got!=tc.want{t.Fatalf("%+v got %d",tc,got)}
 }
}


func TestObservedWindowExpandedPeriodFinalityAndScope(t *testing.T){
 for _,period:=range []PeriodKey{Period1m,Period2m,Period3m,Period5m,Period10m,Period15m,Period20m,Period30m,Period45m,Period1h,Period2h,Period3h,Period4h}{
  t.Run(string(period),func(t *testing.T){
   cfg,p,now:=persistentFixture(t)
   step:=persistentStep(period)
   p.rows=nativeFixture(now.Unix()-200*step,200,step)
   g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
   ctx:=t.Context()
   got,err:=g.GetFreshCandlesticks(ctx,"SOXL.US",period,200,AdjustNone,SessionAll,PriorityHigh)
   if err!=nil||got.Source!="upstream"||!reflect.DeepEqual(got.Candles,p.rows){t.Fatal("fresh contract",err)}
   waitFreshWindow(t,g)
   if g.persistent.freshWrites.Load()!=1||g.persistent.freshRows.Load()!=199||g.persistent.unsafe.Load(){t.Fatalf("closed rows %+v",g.persistent.health())}
   key,epoch,ok:=g.cachedPersistentKey(ctx,"SOXL.US",period,AdjustNone,SessionAll)
   if !ok{t.Fatal("missing scope")}
   bars,hit,err:=g.persistent.store.ReadPage(ctx,key,persistence.LatestObservedWindow,now.Unix()-1,now.Unix())
   if err!=nil||!hit||!reflect.DeepEqual(fromDisk(bars),p.rows[:199]){t.Fatal("closed manifest",hit,len(bars),err)}
   last:=p.rows[199].Time
   snap,err:=g.persistent.store.ReadRange(ctx,key,persistence.Range{From:last,To:last})
   if err!=nil||snap.Covered||len(snap.Bars)!=0{t.Fatal("forming row persisted",snap,err)}
   // A gap after reservation fences the original worker, even on
   // newly admitted periods. It cannot bless a stale observation.
   o:=g.observe(ctx,key,epoch)
   if o==nil{t.Fatal("missing observation")}
   if err=g.persistent.store.MarkDirty(ctx,key,persistence.Range{From:p.rows[0].Time,To:last});err!=nil{t.Fatal(err)}
   g.queueFreshWindow(ctx,o,p.rows,200)
   waitFreshWindow(t,g)
   if g.persistent.freshWrites.Load()!=1||g.persistent.unsafe.Load(){t.Fatal("stale write accepted or store poisoned")}
  })
 }
 for _,p:=range []PeriodKey{Period1d,Period1w,Period1M,Period1Q,Period1y,PeriodKey("unknown"),PeriodKey("")}{
  if persistentObservedWindowPeriod(p){t.Fatal("unexpected expanded period",p)}
 }
}


func TestObservedWindowCalendarAndAdjustRemainExcluded(t *testing.T){
 cases:=[]struct{period PeriodKey;adjust AdjustMode}{
  {Period1d,AdjustNone},{Period1w,AdjustNone},{Period1M,AdjustNone},{Period1Q,AdjustNone},{Period1y,AdjustNone},
  {Period2m,AdjustForward},{Period4h,AdjustForward},
 }
 for _,tc:=range cases{
  t.Run(string(tc.period)+"/"+string(tc.adjust),func(t *testing.T){
   cfg,p,now:=persistentFixture(t)
   p.rows=denseFixture(now.Unix()-202*60,200)
   g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
   for range 2{
    got,err:=g.GetFreshCandlesticks(t.Context(),"SOXL.US",tc.period,200,tc.adjust,SessionAll,PriorityHigh)
    if err!=nil||got.Source!="upstream"||!reflect.DeepEqual(got.Candles,p.rows){t.Fatal("fresh bypass",err)}
   }
   waitFreshWindow(t,g)
   if g.persistent.freshWrites.Load()!=0||g.persistent.freshWindowWrites.Load()!=0||g.persistent.unsafe.Load()||!reflect.DeepEqual(p.counts,[]int{200,200}){t.Fatalf("unexpected admission counts=%v health=%+v",p.counts,g.persistent.health())}
  })
 }
}
