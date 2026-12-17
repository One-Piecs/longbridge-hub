package hub

import(
 "context"
 "errors"
 "fmt"

 "github.com/One-Piecs/longbridge-hub/v2/hub/persistence"
)

// Conservative T3 pilot. No disk rows enter the Fresh response. A complete
// dense closed prefix of an actual large wire page can seed later normal reads.
// The pre-wire cut is read-only and consumed exactly once by the wire leader.
// No new background worker or IO in websocket callbacks.
func(g *MarketGateway) persistFreshDense(ctx context.Context,result freshCandleResult,version uint64)bool{
 o:=result.cut
 if o==nil||ctx.Err()!=nil{return false}
 p:=g.persistent
 if p==nil||p.store==nil{return false}
 period:=PeriodKey(o.key.Period)
 if period!=Period1m&&period!=Period5m{return false}
 skip:=func()bool{p.freshWriteSkipped.Add(1);return false}
 rows:=result.wireRows
 if len(rows)<200||len(rows)>1000{return skip()}
 session:=SessionMode(o.key.Session)
 cut:=nativeClosedBefore(period,o.started)
 end:=len(rows)
 for end>0&&rows[end-1].Time>cut{end--}
 if end==0{return skip()}
 closed:=rows[:end]
 if !nativeDenseRows(closed,session,persistentStep(period)){return skip()}
 // Reject duplicate or invalid forming rows too: don't certify a malformed
 // vendor page merely because its closed prefix happens to be dense.
 for i,b:=range rows{if !eligibleDiskRow(b,session)||(i>0&&b.Time<=rows[i-1].Time){return skip()}}
 guard:=&cacheObservation{key:o.key,epoch:o.epoch,dirtyVersion:version}
 if !g.sameCacheScope(ctx,guard){return skip()}
 io,cancel:=context.WithTimeout(ctx,persistentIOTimeout);defer cancel()
 proof:=persistence.Proof{Range:persistence.Range{From:closed[0].Time,To:closed[len(closed)-1].Time},Evidence:fmt.Sprintf("dense-v1:%d",o.started.Unix())}
 p.ttlSlot(o.key.Symbol,period).bump()
 err:=p.store.CommitFreshDense(io,o.key,o.cut,toDisk(closed),proof)
 if err!=nil{
  if !errors.Is(err,persistence.ErrStale){
   p.failures.Add(1)
   // Fail closed for cache reuse. Fresh response remains actual vendor data.
   p.unsafe.Store(true)
  }
  return skip()
 }
 p.freshWrites.Add(1);p.freshRows.Add(int64(len(closed)))
 return true
}
