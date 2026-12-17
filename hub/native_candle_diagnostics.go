package hub

import "sync/atomic"

// Native transport only. These counters measure attempted SDK calls, not
// an acknowledgement that a packet was written or received. Seed pulls
// include initial, upgrade, rollback and recovery paths. They are a subset
// of latest wire work and must not be added to it.
type nativeWireCounter struct{
 tokenWait,sdk candleTimingCounter
 tokenErrors,sdkAttempts,sdkErrors,panics atomic.Uint64
}
type NativeWireHealth struct{
 TokenWait CandleTiming `json:"tokenWait"`
 TokenErrors uint64 `json:"tokenErrors"`
 SDKAttempts uint64 `json:"sdkAttempts"`
 SDK CandleTiming `json:"sdk"`
 SDKErrors uint64 `json:"sdkErrors"`
 Panics uint64 `json:"panics"`
}
func(c *nativeWireCounter)snapshot()NativeWireHealth{
 return NativeWireHealth{TokenWait:c.tokenWait.snapshot(),TokenErrors:c.tokenErrors.Load(),SDKAttempts:c.sdkAttempts.Load(),SDK:c.sdk.snapshot(),SDKErrors:c.sdkErrors.Load(),Panics:c.panics.Load()}
}
type nativeCandleCounters struct{
 latest,history nativeWireCounter
 seedRuns,seedRequestedRows,seedReturnedRows,seedErrors,seedCount1000 atomic.Uint64
 seedPull candleTimingCounter
}
type NativeCandleHealth struct{
 Latest NativeWireHealth `json:"latest"`
 History NativeWireHealth `json:"history"`
 SeedRuns uint64 `json:"seedRuns"`
 SeedRequestedRows uint64 `json:"seedRequestedRows"`
 SeedReturnedRows uint64 `json:"seedReturnedRows"`
 SeedErrors uint64 `json:"seedErrors"`
 SeedCount1000 uint64 `json:"seedCount1000"`
 SeedPull CandleTiming `json:"seedPull"`
}
func(u *LongbridgeUpstream) NativeCandleDiagnostics()NativeCandleHealth{
 c:=&u.candleTelemetry
 return NativeCandleHealth{Latest:c.latest.snapshot(),History:c.history.snapshot(),SeedRuns:c.seedRuns.Load(),SeedRequestedRows:c.seedRequestedRows.Load(),SeedReturnedRows:c.seedReturnedRows.Load(),SeedErrors:c.seedErrors.Load(),SeedCount1000:c.seedCount1000.Load(),SeedPull:c.seedPull.snapshot()}
}
func nativeCandleHealth(up UpstreamQuoteClient)*NativeCandleHealth{
 if source,ok:=up.(interface{NativeCandleDiagnostics()NativeCandleHealth});ok{
  v:=source.NativeCandleDiagnostics()
  return &v
 }
 return nil
}
