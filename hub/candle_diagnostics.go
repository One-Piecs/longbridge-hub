package hub

import(
 "context"
 "sync/atomic"
 "time"
)

// Fixed labels only. L0/L1 and dispatch count gateway calls, while L2
// admissions and task timings count actual leader work, not every waiter.
type latestBypass int
const(
 bypassNone latestBypass=iota
 bypassDisabled
 bypassStore
 bypassIntegrity
 bypassPeriod
 bypassAdjust
 bypassMarket
 bypassMeta
 bypassRecovery
 bypassEpoch
 bypassEntitlement
 bypassCount
 bypassReservation
 bypassLimit
)
var bypassNames=[bypassLimit]string{"none","disabled","store","integrity","period","adjust","market","meta","recovery","epoch","entitlement","count","reservation"}

type CandleTiming struct{
 Calls uint64 `json:"calls"`
 TotalUs uint64 `json:"totalUs"`
}
type candleTimingCounter struct{calls,total atomic.Uint64}
func(c *candleTimingCounter)record(d time.Duration){c.total.Add(uint64(max(0,d.Microseconds())));c.calls.Add(1)}
func(c *candleTimingCounter)snapshot()CandleTiming{return CandleTiming{c.calls.Load(),c.total.Load()}}

type CandleTaskTiming struct{
 Scheduled uint64 `json:"scheduled"`
 Completed uint64 `json:"completed"`
 Errors uint64 `json:"errors"`
 Queue CandleTiming `json:"queue"`
 Execution CandleTiming `json:"execution"`
 ReturnedRows uint64 `json:"returnedRows"`
}
type candleTaskCounter struct{
 scheduled,completed,errors,returnedRows atomic.Uint64
 queue,execution candleTimingCounter
}
func(c *candleTaskCounter)snapshot()CandleTaskTiming{if c==nil{return CandleTaskTiming{}};return CandleTaskTiming{c.scheduled.Load(),c.completed.Load(),c.errors.Load(),c.queue.snapshot(),c.execution.snapshot(),c.returnedRows.Load()}}

// Keep existing limiter label and semantics. Queue is call-to-callback
// elapsed time, execution includes upstream token admission, transport and
// normalization. It is NOT pure network RTT. Cancellation may return before
// an already running callback finishes; these are independent populations.
func diagnoseCandleTask[T any](c *candleTaskCounter,l *PriorityRateLimiter,ctx context.Context,priority Priority,label string,fn func(context.Context)(T,error))(T,error){
 if c==nil{return ScheduleTyped(l,ctx,priority,label,fn)}
 start:=time.Now();c.scheduled.Add(1)
 return ScheduleTyped(l,ctx,priority,label,func(inner context.Context)(out T,err error){
  dispatched:=time.Now()
  c.queue.record(dispatched.Sub(start))
  defer func(){c.execution.record(time.Since(dispatched));c.completed.Add(1)}()
  out,err=fn(inner)
  if err!=nil{c.errors.Add(1)}else{
   switch v:=any(out).(type){
   case []NormalizedCandlestick:c.returnedRows.Add(uint64(len(v)))
   case freshCandleResult:c.returnedRows.Add(uint64(len(v.rows)))
   }
  }
  return
 })
}

type CandleDiagnosticHealth struct{
 Live uint64 `json:"live"`
 TTL uint64 `json:"ttl"`
 FreshDispatch uint64 `json:"freshDispatch"`
 FreshWiderJoined uint64 `json:"freshWiderJoined"`
 FreshWiderReused uint64 `json:"freshWiderReused"`
 FreshWiderFallbacks uint64 `json:"freshWiderFallbacks"`
 FreshWiderDecisions map[string]uint64 `json:"freshWiderDecisions"`
 NormalDispatch uint64 `json:"normalDispatch"`
 L2Admitted uint64 `json:"l2Admitted"`
 L2AdmittedFull uint64 `json:"l2AdmittedFull"`
 L2Bypass map[string]uint64 `json:"l2Bypass"`
 WindowMerge uint64 `json:"windowMerge"`
 DenseMerge uint64 `json:"denseMerge"`
 HistoryDense uint64 `json:"historyDense"`
 HistoryPage uint64 `json:"historyPage"`
 LegacyDirect uint64 `json:"legacyDirect"`
 NormalTask CandleTaskTiming `json:"normalTask"`
 FreshTask CandleTaskTiming `json:"freshTask"`
 HistoryTask CandleTaskTiming `json:"historyTask"`
 HistoryGapTask CandleTaskTiming `json:"historyGapTask"`
 Reservation CandleTiming `json:"reservation"`
 FullAdmission CandleTiming `json:"fullAdmission"`
}
type candleDiagnosticCounters struct{
 live,ttl,freshDispatch,normalDispatch,admitted,admittedFull,windowMerge,denseMerge,historyDense,historyPage,legacyDirect atomic.Uint64
 bypass [bypassLimit]atomic.Uint64
 normalTask,historyTask,historyGapTask candleTaskCounter
 freshTask *candleTaskCounter
 freshCoordinator *freshCandleCoordinator
 reservation,fullAdmission candleTimingCounter
}
func(c *candleDiagnosticCounters)snapshot()CandleDiagnosticHealth{
 reasons:=make(map[string]uint64,bypassLimit-1)
 for i:=latestBypass(1);i<bypassLimit;i++{reasons[bypassNames[i]]=c.bypass[i].Load()}
 var joined,reused,fallbacks uint64
 wider:=make(map[string]uint64,widerDecisionLimit-2)
 for i:=widerScopeUnknown;i<widerDecisionLimit;i++{
  var n uint64
  if c.freshCoordinator!=nil{n=c.freshCoordinator.widerDecisions[i].Load()}
  wider[freshWiderNames[i]]=n
 }
 if c.freshCoordinator!=nil{joined=c.freshCoordinator.widerJoined.Load();reused=c.freshCoordinator.widerReused.Load();fallbacks=c.freshCoordinator.widerFallbacks.Load()}
 return CandleDiagnosticHealth{FreshWiderDecisions:wider,FreshWiderJoined:joined,FreshWiderReused:reused,FreshWiderFallbacks:fallbacks,Live:c.live.Load(),TTL:c.ttl.Load(),FreshDispatch:c.freshDispatch.Load(),NormalDispatch:c.normalDispatch.Load(),L2Admitted:c.admitted.Load(),L2AdmittedFull:c.admittedFull.Load(),L2Bypass:reasons,WindowMerge:c.windowMerge.Load(),DenseMerge:c.denseMerge.Load(),HistoryDense:c.historyDense.Load(),HistoryPage:c.historyPage.Load(),LegacyDirect:c.legacyDirect.Load(),NormalTask:c.normalTask.snapshot(),FreshTask:c.freshTask.snapshot(),HistoryTask:c.historyTask.snapshot(),HistoryGapTask:c.historyGapTask.snapshot(),Reservation:c.reservation.snapshot(),FullAdmission:c.fullAdmission.snapshot()}
}
