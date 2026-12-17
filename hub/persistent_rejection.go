package hub

import (
 "context"
 "errors"
 "fmt"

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
}
func(g *MarketGateway) captureRejectedPage(ctx context.Context,symbol string,period PeriodKey,adjust AdjustMode,session SessionMode)*rejectedPageObservation{
 if g.persistentTTLSlot(symbol,period,adjust)==nil{return nil}
 k,epoch,ok:=g.persistentKey(ctx,symbol,period,adjust,session)
 if !ok{return nil}
 io,cancel:=context.WithTimeout(ctx,persistentIOTimeout);defer cancel()
 cut,err:=g.persistent.store.CaptureRejectionCut(io,k)
 if err!=nil{g.persistent.failures.Add(1);return nil}
 return &rejectedPageObservation{k,epoch,cut}
}

func(g *MarketGateway) rejectVendorPage(ctx context.Context,symbol string,period PeriodKey,adjust AdjustMode,session SessionMode,o *rejectedPageObservation,err error){
 if !invalidVendorPage(err){return}
 slot:=g.persistentTTLSlot(symbol,period,adjust)
 if slot==nil{return}
 slot.bump()
 // If admission could not identify a trusted scope, fail closed for
 // persistent reuse rather than guessing an account or time envelope.
 if o==nil{g.persistent.unsafe.Store(true);return}
 k,epoch,ok:=g.persistentKey(ctx,symbol,period,adjust,session)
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
func(g *MarketGateway) candleTTLKey(base,symbol string,period PeriodKey,adjust AdjustMode)(string,*atomicTTLSlot,uint64,bool){
 slot:=g.persistentTTLSlot(symbol,period,adjust)
 if slot==nil{return base,nil,0,true}
 v:=slot.load()
 epoch:=int64(0)
 if up,ok:=g.upstream.(interface{UpstreamEpoch() int64});ok{epoch=up.UpstreamEpoch()}
 return fmt.Sprintf("%s:integrity:%d:%d",base,epoch,v),slot,v,!g.persistent.unsafe.Load()&&g.persistent.dirtyPending.Load()==0
}

