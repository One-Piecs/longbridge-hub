package hub

import (
 "context"
 "errors"
 "fmt"
 "time"

 "github.com/One-Piecs/longbridge-hub/v2/hub/persistence"
)

func invalidVendorPage(err error)bool{
 var e *HubError
 return errors.As(err,&e)&&e.Code=="INVALID_VENDOR_CANDLES"
}

func(p *persistentCache) ttlSlot(symbol string,period PeriodKey)*atomicTTLSlot {
 // A fixed, bounded hash table. Full cache keys still include symbol,
 // period, session, count and adjustment.
 var h uint32=2166136261
 for _,part:=range []string{symbol,":",string(period)}{
  for i:=0;i<len(part);i++{h=(h^uint32(part[i]))*16777619}
 }
 return &atomicTTLSlot{p:p,index:h%256}
}
type atomicTTLSlot struct{p *persistentCache;index uint32}
func(s *atomicTTLSlot)load()uint64{return s.p.ttlVersions[s.index].Load()}
func(s *atomicTTLSlot)bump(){s.p.ttlVersions[s.index].Add(1)}
func(g *MarketGateway) persistentTTLSlot(symbol string,period PeriodKey,adjust AdjustMode)*atomicTTLSlot{
 if g.persistent==nil||g.persistent.store==nil||adjust!=AdjustNone||!persistentNativePeriod(period)||MustDetectMarket(symbol)!=MarketUS{return nil}
 return g.persistent.ttlSlot(symbol,period)
}

// A raw malformed page invalidates old TTL keys before durable revocation.
// Fresh success also rotates the key so an older ordinary response cannot
// overwrite its result. The live ring is not mutated by HTTP.
type rejectedPageObservation struct{
 key persistence.Series
 epoch int64
 cut persistence.RejectionCut
 started time.Time
}
func(g *MarketGateway) captureRejectedPage(ctx context.Context,symbol string,period PeriodKey,adjust AdjustMode,session SessionMode)*rejectedPageObservation{
 if g.persistentTTLSlot(symbol,period,adjust)==nil{return nil}
 k,epoch,ok:=g.persistentKey(ctx,symbol,period,adjust,session)
 if !ok{return nil}
 io,cancel:=context.WithTimeout(ctx,persistentIOTimeout);defer cancel()
 cut,err:=g.persistent.store.CaptureRejectionCut(io,k)
 if err!=nil{g.persistent.failures.Add(1);return nil}
 return &rejectedPageObservation{k,epoch,cut,g.now()}
}

func(g *MarketGateway) rejectVendorPage(ctx context.Context,symbol string,period PeriodKey,adjust AdjustMode,session SessionMode,o *rejectedPageObservation,err error){
 if !invalidVendorPage(err){return}
 slot:=g.persistentTTLSlot(symbol,period,adjust)
 if slot==nil{return}
 slot.bump()
 // If admission could not identify a trusted scope, fail closed for
 // persistent reuse rather than guessing an account or time envelope.
 if o==nil{g.persistent.unsafe.Store(true);return}
 k,epoch,ok:=g.cachedPersistentKey(ctx,symbol,period,adjust,session)
 if !ok||k!=o.key||epoch!=o.epoch{
  // A different account/epoch cannot authorize mutation of the old scope.
  g.persistent.unsafe.Store(true)
  return
 }
 io,cancel:=context.WithTimeout(context.WithoutCancel(ctx),persistentIOTimeout);defer cancel()
 n,e:=g.persistent.store.RevokeRejectedPage(io,o.key,o.cut)
 if e!=nil{g.persistent.failures.Add(1);g.persistent.unsafe.Store(true);return}
 g.persistent.rejectedViews.Add(int64(n))
}

// A cache key captured before an integrity event can never become a hit
// again. On dirty/unsafe state skip the TTL path rather than caching fallback.
func(g *MarketGateway) candleTTLKey(ctx context.Context,base,symbol string,period PeriodKey,adjust AdjustMode,session SessionMode)(string,*atomicTTLSlot,uint64,bool){
 slot:=g.persistentTTLSlot(symbol,period,adjust)
 if slot==nil{return base,nil,0,true}
 v:=slot.load()
 k,epoch,ok:=g.cachedPersistentKey(ctx,symbol,period,adjust,session)
 if !ok{return base+":unscoped",slot,v,false}
 return fmt.Sprintf("%s:integrity:%s:%d:%d",base,k.Namespace,epoch,v),slot,v,slot.load()==v&&!g.persistent.unsafe.Load()&&g.persistent.dirtyPending.Load()==0
}

func(g *MarketGateway) sameCandleTTLKey(ctx context.Context,key,base,symbol string,period PeriodKey,adjust AdjustMode,session SessionMode)bool{
 current,_,_,ok:=g.candleTTLKey(ctx,base,symbol,period,adjust,session)
 return ok&&current==key
}



// HTTP fresh success compares actual closed vendor rows after shared fetch.
// The audit-only caller still owns its existing durable write transaction.
func(g *MarketGateway) compareFreshPage(ctx context.Context,result freshCandleResult){
 o:=result.cut
 if o==nil{return}
 period:=PeriodKey(o.key.Period)
 session:=SessionMode(o.key.Session)
 rows:=result.wireRows
 end:=len(rows)
 for end>0&&rows[end-1].Time>nativeClosedBefore(period,o.started){end--}
 if end==0||end>1000{return}
 rows=rows[:end]
 for i,b:=range rows{if !eligibleDiskRow(b,session)||(i>0&&b.Time<=rows[i-1].Time){return}}
 k,epoch,ok:=g.cachedPersistentKey(ctx,o.key.Symbol,period,AdjustNone,session)
 if !ok||k!=o.key||epoch!=o.epoch{return}
 io,cancel:=context.WithTimeout(context.WithoutCancel(ctx),persistentIOTimeout);defer cancel()
 count,err:=g.persistent.store.CompareObservedPage(io,k,o.cut,toDisk(rows))
 if err!=nil{g.persistent.failures.Add(1);g.persistent.unsafe.Store(true);return}
 if count>0{g.persistent.ttlSlot(k.Symbol,period).bump();g.persistent.divergentViews.Add(int64(count))}
}


// Compare the actual closed prefix and return a write continuation derived
// inside the SAME store transaction. The original pre-wire observation's
// age, scope and dirty version remain unchanged. A genuine competing write
// or invalidation still fences this response, including between comparison
// and asynchronous commit.
func(g *MarketGateway) compareFreshWindowForWrite(ctx context.Context,result freshCandleResult,o *cacheObservation)*cacheObservation{
 if o==nil||result.cut==nil||o.auditSiblingGeneration==nil{return nil}
 if !g.sameCacheScope(ctx,o){
  g.compareFreshPage(ctx,result)
  return nil
 }
 period:=PeriodKey(o.key.Period);session:=SessionMode(o.key.Session)
 rows:=result.wireRows
 end:=len(rows)
 for end>0&&rows[end-1].Time>nativeClosedBefore(period,o.start){end--}
 if end==0||end>1000{return nil}
 rows=rows[:end]
 for i,b:=range rows{if !eligibleDiskRow(b,session)||(i>0&&b.Time<=rows[i-1].Time){return nil}}
 if result.cut.key!=o.key||result.cut.epoch!=o.epoch||result.cut.cut.Source!=o.token||result.cut.cut.Sibling!=*o.auditSiblingGeneration{return nil}
 io,cancel:=context.WithTimeout(context.WithoutCancel(ctx),persistentIOTimeout);defer cancel()
 // Fence TTL readers before comparison and retain the existing Fresh
 // response's final rotation. No change to live rings.
 g.persistent.ttlSlot(o.key.Symbol,period).bump()
 revoked,next,ok,err:=g.persistent.store.CompareObservedPageForWrite(io,o.key,result.cut.cut,toDisk(rows))
 if err!=nil{g.persistent.failures.Add(1);g.persistent.unsafe.Store(true);return nil}
 if revoked>0{g.persistent.divergentViews.Add(int64(revoked))}
 if !ok||ctx.Err()!=nil||!g.sameCacheScope(ctx,o){return nil}
 copy:=*o
 copy.token=next.Source
 copy.auditSiblingGeneration=&next.Sibling
 return &copy
}
