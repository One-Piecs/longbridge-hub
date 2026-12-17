package hub

import(
 "context"
 "errors"
 "reflect"
 "testing"
 "time"
)

func TestCanceledCapacityReclaimedBeforeAdmission(t *testing.T){
 l:=NewPriorityRateLimiter(RateLimiterOptions{MaxConcurrent:1,MaxQueueSize:1})
 defer l.Close()
 ctx,cancel:=context.WithCancel(t.Context());cancel()
 stale:=&queuedTask{priority:PriorityLow,ctx:ctx,done:make(chan taskResult,1),fn:func(context.Context)(any,error){panic("canceled callback")}}
 // Model a canceled waiter whose cleanup has not yet acquired l.mu.
 l.mu.Lock();l.lowQueue=append(l.lowQueue,stale);l.mu.Unlock()
 v,err:=l.Do(t.Context(),PriorityHigh,"active",func(context.Context)(any,error){return "ok",nil})
 if err!=nil||v!="ok"{t.Fatal(v,err)}
 got:=<-stale.done
 if got.started||!errors.Is(got.err,context.Canceled)||!stale.removed{t.Fatal(got)}
 if stats:=l.Stats();stats.QueuedLow!=0||stats.TotalExecuted!=1{t.Fatal(stats)}
}

func TestCanceledAfterSelectionSkipsCallback(t *testing.T){
 l:=NewPriorityRateLimiter(RateLimiterOptions{MaxConcurrent:1})
 defer l.Close()
 ctx,cancel:=context.WithCancel(t.Context());cancel()
 task:=&queuedTask{label:"history_candlesticks",ctx:ctx,done:make(chan taskResult,1),removed:true,fn:func(context.Context)(any,error){t.Error("canceled task invoked");return nil,nil}}
 l.mu.Lock();l.inFlight=1;l.historyInFlight=1;l.mu.Unlock()
 l.runTask(task)
 got:=<-task.done
 if got.started||!errors.Is(got.err,context.Canceled){t.Fatal(got)}
 if st:=l.Stats();st.InFlight!=0||st.HistoryInFlight!=0{t.Fatal(st)}
}

func TestPreCanceledAdmissionDoesNotConsumeAnyToken(t *testing.T){
 l:=NewPriorityRateLimiter(RateLimiterOptions{Burst:10,HistoryBurst:10})
 defer l.Close()
 ctx,cancel:=context.WithCancel(t.Context());cancel()
 for _,group:=range []string{wireGroupWire,wireGroupHistory,wireGroupControl}{
  if err:=l.consumeWireToken(ctx,group);!errors.Is(err,context.Canceled){t.Fatal(group,err)}
 }
 st:=l.Stats()
 if st.WireTokensConsumed!=0||st.HistoryWireTokensUsed!=0||st.ControlWireTokensUsed!=0{t.Fatal(st)}
}

func TestAlreadyPromotedTaskEntersHighQueue(t *testing.T){
 l:=NewPriorityRateLimiter(RateLimiterOptions{MaxConcurrent:1})
 defer l.Close()
 // Keep the slot occupied without starting a real supplier task.
 l.mu.Lock();l.inFlight=1;l.mu.Unlock()
 ctx,cancel:=context.WithTimeout(t.Context(),3*time.Second);defer cancel()
 p:=&sharedPriority{};p.promote()
 shared:=context.WithValue(ctx,sharedPriorityKey{},p)
 done:=make(chan error,1)
 go func(){_,e:=l.Do(shared,PriorityLow,"promoted",func(context.Context)(any,error){return "ok",nil});done<-e}()
 waitSharedRecovery(t,func()bool{return l.Stats().QueuedHigh==1})
 l.mu.Lock();if len(l.lowQueue)!=0{t.Error("promoted task entered low queue")};l.inFlight=0;l.pumpLocked();l.mu.Unlock()
 if err:=<-done;err!=nil{t.Fatal(err)}
}

func holdFreshSlot(t *testing.T,g *MarketGateway,ctx context.Context)func(){
 t.Helper()
 hold,entered,done:=make(chan struct{}),make(chan struct{}),make(chan struct{})
 go func(){defer close(done);_,_=g.Limiter.Do(ctx,PriorityHigh,"test_hold",func(c context.Context)(any,error){close(entered);select{case <-hold:return nil,nil;case <-c.Done():return nil,c.Err()}})}()
 select{case <-entered:case <-ctx.Done():t.Fatal(ctx.Err())}
 return func(){close(hold);<-done}
}

func TestFreshQueuedScopeChangeSkipsSupplier(t *testing.T){
 cfg,p,now:=persistentFixture(t);cfg.MaxConcurrent=1
 u:=&scopedWireFixture{persistentTestUpstream:p,started:make(chan int64,4),release:make(chan struct{})}
 u.epoch.Store(1)
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:u,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
 ctx,cancel:=context.WithTimeout(t.Context(),5*time.Second);defer cancel()
 release:=holdFreshSlot(t,g,ctx)
 done:=make(chan error,1)
 go func(){_,e:=g.GetFreshCandlesticks(ctx,"SOXL.US",Period1m,20,AdjustNone,SessionAll,PriorityHigh);done<-e}()
 waitSharedRecovery(t,func()bool{return g.Limiter.Stats().QueuedHigh==1})
 u.epoch.Store(2)
 release()
 e:=<-done
 var he *HubError
 if !errors.As(e,&he)||he.Code!="CANDLE_SCOPE_CHANGED"||u.calls.Load()!=0{t.Fatal(e,u.calls.Load())}
}

type widerBurstUpstream struct{
 *persistentTestUpstream
 failure error
}
func(u *widerBurstUpstream)Candlesticks(ctx context.Context,sym string,period PeriodKey,n int,adjust AdjustMode,session SessionMode)([]NormalizedCandlestick,error){
 if n==1000&&u.failure!=nil{u.counts=append(u.counts,n);return nil,u.failure}
 return u.persistentTestUpstream.Candlesticks(ctx,sym,period,n,adjust,session)
}

func TestFreshThousandBurstAndErrorIsolation(t *testing.T){
 for _,kind:=range []string{"full","invalid","quota"}{
  t.Run(kind,func(t *testing.T){
   cfg,p,now:=persistentFixture(t);cfg.MaxConcurrent=1
   p.rows=denseFixture(now.Unix()-1002*60,1001)
   u:=&widerBurstUpstream{persistentTestUpstream:p}
   if kind=="invalid"{u.failure=NewHubError(502,"INVALID_VENDOR_CANDLES","invalid fixture")}
   if kind=="quota"{u.failure=NewHubError(429,"UPSTREAM_RATE_LIMITED","quota fixture")}
   g:=NewMarketGateway(MarketGatewayOptions{Upstream:u,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
   ctx,cancel:=context.WithTimeout(t.Context(),5*time.Second);defer cancel()
   release:=holdFreshSlot(t,g,ctx)
   type outcome struct{n int;v KlineResult;e error}
   out:=make(chan outcome,3)
   request:=func(n int,priority Priority){v,e:=g.GetFreshCandlesticks(ctx,"SOXL.US",Period1m,n,AdjustNone,SessionAll,priority);out<-outcome{n,v,e}}
   go request(1000,PriorityLow)
   waitSharedRecovery(t,func()bool{return g.Limiter.Stats().QueuedLow==1})
   go request(5,PriorityHigh)
   want:=2
   if kind=="full"{want=3;go request(200,PriorityHigh)}
   waitSharedRecovery(t,func()bool{
    sf:=g.freshCandles.sf;sf.mu.Lock();defer sf.mu.Unlock()
    if len(sf.inflight)!=1{return false}
    for _,call:=range sf.inflight{return call.waiters==want}
    return false
   })
   release()
   for range want{
    r:=<-out
    fail:=kind=="quota"||kind=="invalid"&&r.n==1000
    if fail{if r.e==nil{t.Fatal("expected error",r.n)};continue}
    if r.e!=nil||r.v.Source!="upstream"||len(r.v.Candles)!=r.n||!reflect.DeepEqual(r.v.Candles,p.rows[len(p.rows)-r.n:]){t.Fatal(r.n,r.e)}
    if kind=="full"&&r.n!=1000&&!r.v.Coalesced{t.Fatal("not shared",r.n)}
   }
   waitFreshWindow(t,g)
   h:=g.candleDiagnostics.snapshot()
   switch kind{
   case "full":
    if !reflect.DeepEqual(p.counts,[]int{1000})||h.FreshWiderReused!=2{t.Fatal(p.counts,h)}
    // The fixture ends at now-120s; all 1000 returned rows are
    // closed at the independently known 75s finality cutoff.
    expected:=p.rows[len(p.rows)-1000:]
    if expected[len(expected)-1].Time!=now.Unix()-120{t.Fatal("unexpected fixture boundary")}
    if g.persistent.freshWrites.Load()!=1||g.persistent.freshRows.Load()!=1000||g.persistent.unsafe.Load(){t.Fatalf("large fresh write not committed: %+v",g.persistent.health())}
    key,_,ok:=g.cachedPersistentKey(ctx,"SOXL.US",Period1m,AdjustNone,SessionAll)
    if !ok{t.Fatal("missing persisted series scope")}
    r,ok,err:=g.persistent.store.LatestRange(ctx,key)
    if err!=nil||!ok||r.From!=expected[0].Time||r.To!=expected[len(expected)-1].Time{t.Fatal("closed proof range",r,ok,err)}
    snap,err:=g.persistent.store.ReadRange(ctx,key,r)
    if err!=nil||!snap.Covered||!reflect.DeepEqual(fromDisk(snap.Bars),expected){t.Fatal("durable rows differ from vendor snapshot",len(snap.Bars),err)}
   case "invalid":if !reflect.DeepEqual(p.counts,[]int{1000,20})||h.FreshWiderFallbacks!=1{t.Fatal(p.counts,h)}
   case "quota":if !reflect.DeepEqual(p.counts,[]int{1000})||h.FreshWiderFallbacks!=0{t.Fatal(p.counts,h)}
   }
  })
 }
}
