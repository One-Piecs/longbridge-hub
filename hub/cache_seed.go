package hub

import (
 "context"
 "net/http"
)

const CacheSeedContract="closed-dense-seed-v1"

// A local-only seed is a bounded display candidate, not latest history
// or permission to calculate signals. No manifest inference or synthesis.
type CacheSeed struct{
 Contract string `json:"contract"`
 Scope string `json:"scope"`
 RequestID string `json:"requestId"`
 Hit bool `json:"hit"`
 Evidence string `json:"evidence,omitempty"`
 Candles []NormalizedCandlestick `json:"candles"`
 FirstTime int64 `json:"firstTime,omitempty"`
 LastTime int64 `json:"lastTime,omitempty"`
 VerifiedAt int64 `json:"verifiedAt,omitempty"`
 Fresh bool `json:"fresh"`
 Complete bool `json:"complete"`
 Source string `json:"source"`
}

func(g *MarketGateway) GetCacheSeed(ctx context.Context,o HistoryKlineOptions,scope,requestID string)(CacheSeed,error){
 miss:=CacheSeed{Contract:CacheSeedContract,Scope:scope,RequestID:requestID,Candles:[]NormalizedCandlestick{},Source:"persistent-cache"}
 if !freshHistoryEligible(o)||o.Count<1||o.Count>1000||!validFreshHistoryRequestID(requestID){
  return miss,NewHubError(400,"UNSUPPORTED_CACHE_SEED","cache seed requires raw native US 1m/5m, supported session and count")
 }
 if err:=ctx.Err();err!=nil{return miss,err}
 if !g.freshHistoryScopeCurrent(ctx,o,scope){return miss,changedCandleScope()}
 p:=g.persistent
 // The scope helper requires a locally cached profile and open store.
 // Never call ordinary gateway methods or Meta here, including on a miss.
 if p.unsafe.Load()||p.dirtyPending.Load()!=0{return miss,nil}
 k,epoch,ok:=g.cachedPersistentKey(ctx,o.Symbol,o.Period,o.Adjust,o.Session)
 if !ok{return miss,nil}
 version:=p.dirtyVersion.Load()
 slot:=p.ttlSlot(o.Symbol,o.Period)
 ttl:=slot.load()
 io,cancel:=context.WithTimeout(ctx,persistentIOTimeout);defer cancel()
 cut,err:=p.store.CaptureRejectionCut(io,k)
 if err!=nil||cut.Source==0{return miss,nil}
 r,ok,err:=p.store.LatestRange(io,k)
 now:=g.now()
 // A recent, single proven interval only. The newest proof may be stale
 // or short; don't scan for older alternatives or jump across a gap.
 if err!=nil||!ok||r.To<now.Add(-persistentProofAge).Unix()||r.To>nativeClosedBefore(o.Period,now){return miss,nil}
 step:=persistentStep(o.Period)
 if step<=0||r.From<=0||r.To<r.From||(r.To-r.From)%step!=0{return miss,nil}
 r.From=max(r.From,r.To-int64(o.Count-1)*step)
 snap,err:=p.store.ReadRange(io,k,r)
 if err!=nil||!snap.Covered{return miss,nil}
 age,ok:=proofTime(snap.Evidence,now)
 if !ok{return miss,nil}
 rows:=fromDisk(snap.Bars)
 if int64(len(rows))!=(r.To-r.From)/step+1||!nativeDenseRows(rows,o.Session,step)||rows[0].Time!=r.From||rows[len(rows)-1].Time!=r.To{return miss,nil}
 // Recheck durable generations after read, including sibling, so a
 // concurrent revision, prune or revocation cannot validate an old read.
 after,err:=p.store.CaptureRejectionCut(io,k)
 if err!=nil||after!=cut||io.Err()!=nil||slot.load()!=ttl||!g.sameCacheScope(ctx,&cacheObservation{key:k,epoch:epoch,dirtyVersion:version}){return miss,nil}
 if !g.freshHistoryScopeCurrent(ctx,o,scope){return miss,changedCandleScope()}
 miss.Hit=true
 miss.Candles=rows
 miss.Evidence="dense-v1"
 miss.FirstTime=r.From
 miss.LastTime=r.To
 miss.VerifiedAt=age.Unix()
 return miss,nil
}

func(s *HubServer) handleCacheSeed(w http.ResponseWriter,r *http.Request,headOnly bool){
 q:=r.URL.Query()
 if len(q["seedContract"])!=1||q.Get("seedContract")!=CacheSeedContract||len(q["scope"])!=1||len(q.Get("scope"))!=64||len(q["requestId"])!=1||!validFreshHistoryRequestID(q.Get("requestId")){
  s.handleRouteError(w,NewHubError(400,"INVALID_CACHE_SEED_CONTRACT","cache seed requires seedContract, scope and hex requestId"));return
 }
 symbol,err:=NormalizeSymbol(q.Get("symbol"));if err!=nil{s.handleRouteError(w,err);return}
 market,err:=DetectMarket(symbol);if err!=nil{s.handleRouteError(w,err);return}
 period,err:=ParsePeriod(q.Get("period"),Period1m);if err!=nil{s.handleRouteError(w,err);return}
 adjust,err:=ParseAdjustMode(q.Get("adjust"));if err!=nil{s.handleRouteError(w,err);return}
 session,err:=ParseSessionMode(q.Get("session"),market);if err!=nil{s.handleRouteError(w,err);return}
 count,err:=ParsePositiveInt(q.Get("count"),200,1,1000,"count");if err!=nil{s.handleRouteError(w,err);return}
 o:=HistoryKlineOptions{Symbol:symbol,Period:period,Adjust:adjust,Session:session,Count:count}
 seed,err:=s.gateway.GetCacheSeed(r.Context(),o,q.Get("scope"),q.Get("requestId"))
 if err!=nil{s.handleRouteError(w,err);return}
 if !s.gateway.freshHistoryScopeCurrent(r.Context(),o,seed.Scope){s.handleRouteError(w,changedCandleScope());return}
 s.writeJSON(w,http.StatusOK,map[string]any{"symbol":symbol,"period":period,"adjust":adjust,"session":session,"seed":seed},headOnly)
}
