package hub

import (
 "context"
 "errors"
 "sync/atomic"
 "time"
)

// Fixed-cardinality, process-local counters. No symbols, client identifiers,
// timestamps, tokens, raw prices or query strings are retained. Counts are
// completed, validated HTTP gateway calls (including HEAD), not wire commands.
type CandleRequestStats struct{
 Requests uint64 `json:"requests"`
 RequestedRows uint64 `json:"requestedRows"`
 ReturnedRows uint64 `json:"returnedRows"`
 Errors uint64 `json:"errors"`
 ErrorCanceled uint64 `json:"errorCanceled"`
 ErrorDeadline uint64 `json:"errorDeadline"`
 ErrorScope uint64 `json:"errorScope"`
 ErrorInvalidVendor uint64 `json:"errorInvalidVendor"`
 ErrorQuota uint64 `json:"errorQuota"`
 ErrorQueue uint64 `json:"errorQueue"`
 ErrorOther uint64 `json:"errorOther"`
 Coalesced uint64 `json:"coalesced"`
 CountLE20 uint64 `json:"countLE20"`
 Count21To200 uint64 `json:"count21To200"`
 Count201To999 uint64 `json:"count201To999"`
 Count1000 uint64 `json:"count1000"`
 DurationUsTotal uint64 `json:"durationUsTotal"`
 DurationUsMax uint64 `json:"durationUsMax"`
}
type CandleRequestHealth struct{
 NormalLatest CandleRequestStats `json:"normalLatest"`
 FreshLatest CandleRequestStats `json:"freshLatest"`
 LegacyHistory CandleRequestStats `json:"legacyHistory"`
 StrictHistory CandleRequestStats `json:"strictHistory"`
}
type candleRequestCounter struct{
 requests,requestedRows,returnedRows,errors,coalesced atomic.Uint64
 le20,mid,large,full atomic.Uint64
 durationTotal,durationMax atomic.Uint64
 errorCanceled,errorDeadline,errorScope,errorInvalidVendor,errorQuota,errorQueue,errorOther atomic.Uint64
}
type candleRequestCounters struct{
 normalLatest,freshLatest,legacyHistory,strictHistory candleRequestCounter
}
func(c *candleRequestCounter)record(n,rows int,shared bool,err error,d time.Duration){
 c.requestedRows.Add(uint64(n))
 if err!=nil{
  c.errors.Add(1)
  var e *HubError
  switch{
  case errors.Is(err,context.Canceled):c.errorCanceled.Add(1)
  case errors.Is(err,context.DeadlineExceeded):c.errorDeadline.Add(1)
  case errors.As(err,&e):
   switch{
   case e.Code=="CANDLE_SCOPE_CHANGED":c.errorScope.Add(1)
   case e.Code=="INVALID_VENDOR_CANDLES":c.errorInvalidVendor.Add(1)
   case e.Code=="HUB_QUEUE_FULL":c.errorQueue.Add(1)
   case e.Code=="HISTORY_QUOTA_EXCEEDED"||e.HasUpstreamCode(301606)||e.HasUpstreamCode(301607):c.errorQuota.Add(1)
   default:c.errorOther.Add(1)
   }
  default:c.errorOther.Add(1)
  }
 }else{c.returnedRows.Add(uint64(rows))}
 if shared{c.coalesced.Add(1)}
 switch{
 case n<=20:c.le20.Add(1)
 case n<=200:c.mid.Add(1)
 case n<1000:c.large.Add(1)
 default:c.full.Add(1)
 }
 elapsed:=uint64(max(0,d.Microseconds()))
 c.durationTotal.Add(elapsed)
 for old:=c.durationMax.Load();elapsed>old;old=c.durationMax.Load(){if c.durationMax.CompareAndSwap(old,elapsed){break}}
 c.requests.Add(1)
}
func(c *candleRequestCounter)snapshot()CandleRequestStats{
 return CandleRequestStats{Requests:c.requests.Load(),RequestedRows:c.requestedRows.Load(),ReturnedRows:c.returnedRows.Load(),Errors:c.errors.Load(),ErrorCanceled:c.errorCanceled.Load(),ErrorDeadline:c.errorDeadline.Load(),ErrorScope:c.errorScope.Load(),ErrorInvalidVendor:c.errorInvalidVendor.Load(),ErrorQuota:c.errorQuota.Load(),ErrorQueue:c.errorQueue.Load(),ErrorOther:c.errorOther.Load(),Coalesced:c.coalesced.Load(),CountLE20:c.le20.Load(),Count21To200:c.mid.Load(),Count201To999:c.large.Load(),Count1000:c.full.Load(),DurationUsTotal:c.durationTotal.Load(),DurationUsMax:c.durationMax.Load()}
}
func(c *candleRequestCounters)snapshot()CandleRequestHealth{
 return CandleRequestHealth{NormalLatest:c.normalLatest.snapshot(),FreshLatest:c.freshLatest.snapshot(),LegacyHistory:c.legacyHistory.snapshot(),StrictHistory:c.strictHistory.snapshot()}
}
