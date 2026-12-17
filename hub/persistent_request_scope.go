package hub

import (
 "context"
 "fmt"
)

type candleRequestScope struct{
 enabled,known,hasEpoch bool
 namespace string
 epoch int64
}

func(g *MarketGateway) requestScope(ctx context.Context,symbol string,period PeriodKey,adjust AdjustMode,session SessionMode)candleRequestScope{
 var scope candleRequestScope
 if g==nil||g.persistentTTLSlot(symbol,period,adjust)==nil{return scope}
 scope.enabled=true
 if source,ok:=g.upstream.(interface{UpstreamEpoch()int64});ok{
  scope.epoch=source.UpstreamEpoch()
  scope.hasEpoch=true
 }
 k,epoch,ok:=g.persistentKeyWithMeta(ctx,symbol,period,adjust,session,true,false)
 if ok&&(!scope.hasEpoch||scope.epoch==epoch){
  scope.known=true;scope.namespace=k.Namespace;scope.epoch=epoch;scope.hasEpoch=true
 }
 return scope
}

func(s candleRequestScope) key(base string)string{
 if !s.known{return base}
 return fmt.Sprintf("%s:scope:%s:%d",base,s.namespace,s.epoch)
}
func(s candleRequestScope) share()bool{return !s.enabled||s.known}

// A known cut may not silently become unknown, nor switch permissions or
// transport. An unknown initial cut never coalesces; when a native epoch
// accessor is present it still fences that request.
func(s candleRequestScope) current(g *MarketGateway,ctx context.Context,symbol string,period PeriodKey,adjust AdjustMode,session SessionMode)bool{
 if !s.enabled{return true}
 now:=g.requestScope(ctx,symbol,period,adjust,session)
 if s.hasEpoch&&(!now.hasEpoch||s.epoch!=now.epoch){return false}
 return !s.known||(now.known&&now.namespace==s.namespace)
}
func changedCandleScope()error{return NewHubError(503,"CANDLE_SCOPE_CHANGED","Candle request crossed a transport or entitlement boundary; retry in the current scope")}
