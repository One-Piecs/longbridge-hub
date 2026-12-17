package hub

import(
 "context"
 "errors"
 "reflect"
 "testing"
 "time"
)

// Block the only scheduler slot: joins are deterministic and do not
// rely on sleeps to race the vendor callback.
func TestFreshWiderQueuedHTTP(t *testing.T){
 for _,short:=range []bool{false,true}{
  t.Run(map[bool]string{false:"full",true:"short"}[short],func(t *testing.T){
   cfg,p,now:=persistentFixture(t);cfg.MaxConcurrent=1
   n:=201;if short{n=62}
   p.rows=denseFixture(now.Unix()-int64(n+1)*60,n)
   g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
   defer g.Close()
   ctx,cancel:=context.WithTimeout(t.Context(),5*time.Second);defer cancel()
   hold:=make(chan struct{});entered:=make(chan struct{});blockDone:=make(chan struct{})
   go func(){defer close(blockDone);_,_=g.Limiter.Do(ctx,PriorityHigh,"test_hold",func(c context.Context)(any,error){close(entered);select{case <-hold:return nil,nil;case <-c.Done():return nil,c.Err()}})}()
   <-entered
   type outcome struct{v KlineResult;err error}
   big,small:=make(chan outcome,1),make(chan outcome,1)
   go func(){v,e:=g.GetFreshCandlesticks(ctx,"SOXL.US",Period1m,200,AdjustNone,SessionAll,PriorityLow);big<-outcome{v,e}}()
   waitSharedRecovery(t,func()bool{return g.Limiter.Stats().QueuedLow==1})
   go func(){v,e:=g.GetFreshCandlesticks(ctx,"SOXL.US",Period1m,5,AdjustNone,SessionAll,PriorityHigh);small<-outcome{v,e}}()
   // Promotion is observable while the only slot remains blocked.
   waitSharedRecovery(t,func()bool{return g.Limiter.Stats().QueuedHigh==1&&g.Limiter.Stats().QueuedLow==0})
   close(hold);<-blockDone
   a,b:=<-big,<-small
   if a.err!=nil||b.err!=nil||a.v.Source!="upstream"||b.v.Source!="upstream"||len(b.v.Candles)!=5||!reflect.DeepEqual(b.v.Candles,p.rows[len(p.rows)-5:]){t.Fatal(a.err,b.err,b.v)}
   waitFreshWindow(t,g)
   h:=g.candleDiagnostics.snapshot()
   if h.FreshWiderJoined!=1{t.Fatal(h)}
   if short{
    if !reflect.DeepEqual(p.counts,[]int{200,20})||h.FreshWiderFallbacks!=1||h.FreshWiderReused!=0||b.v.Coalesced{t.Fatal(p.counts,h)}
   }else{
    if !reflect.DeepEqual(p.counts,[]int{200})||h.FreshWiderReused!=1||h.FreshWiderFallbacks!=0||!b.v.Coalesced{t.Fatal(p.counts,h)}
   }
   // Completed wider results cannot satisfy a later Fresh request.
   if _,err:=g.GetFreshCandlesticks(ctx,"SOXL.US",Period1m,5,AdjustNone,SessionAll,PriorityHigh);err!=nil{t.Fatal(err)}
   if p.counts[len(p.counts)-1]!=20||len(p.counts)!=map[bool]int{false:2,true:3}[short]{t.Fatal(p.counts)}
  })
 }
}

func TestSingleflightQueuedCrossJoinSealAndCancellation(t *testing.T){
 sf:=NewSingleflight[int]()
 ctx,cancel:=context.WithTimeout(t.Context(),3*time.Second);defer cancel()
 entered:=make(chan struct{});seal:=make(chan struct{});sealed:=make(chan struct{});release:=make(chan struct{})
 leader:=make(chan error,1)
 go func(){_,_,err:=sf.DoPriority(ctx,"wide",PriorityLow,func(c context.Context)(int,error){
  close(entered)
  select{case <-seal:case <-c.Done():return 0,c.Err()}
  sealCrossJoin(c);close(sealed)
  select{case <-release:return 7,nil;case <-c.Done():return 0,c.Err()}
 });leader<-err}()
 <-entered
 followerCtx,stop:=context.WithCancel(ctx);follower:=make(chan error,1)
 go func(){_,i,e:=sf.tryJoinQueued(followerCtx,"small",[]string{"wide"},PriorityHigh);if i!=0{follower<-errors.New("not joined");return};follower<-e}()
 waitSharedRecovery(t,func()bool{sf.mu.Lock();defer sf.mu.Unlock();return sf.inflight["wide"]!=nil&&sf.inflight["wide"].waiters==2})
 stop()
 if e:=<-follower;!errors.Is(e,context.Canceled){t.Fatal(e)}
 close(seal);<-sealed
 if _,i,e:=sf.tryJoinQueued(ctx,"other",[]string{"wide"},PriorityHigh);i!=-1||e!=nil{t.Fatal("joined after dispatch",i,e)}
 close(release)
 if e:=<-leader;e!=nil{t.Fatal(e)}
 if sf.PendingCount()!=0{t.Fatal("leak")}
 if _,i,e:=sf.tryJoinQueued(ctx,"small",[]string{"wide"},PriorityHigh);i!=-1||e!=nil{t.Fatal("replayed completion")}
}

func TestWiderFreshPageRejectsInvalidSequence(t *testing.T){
 rows:=denseFixture(6000,200)
 if !validWiderFreshPage(rows,200,SessionAll){t.Fatal("valid page")}
 if validWiderFreshPage(rows[:199],200,SessionAll){t.Fatal("short")}
 rows[1].Time=rows[0].Time;rows[1].Timestamp=rows[0].Timestamp
 if validWiderFreshPage(rows,200,SessionAll){t.Fatal("duplicate")}
}
