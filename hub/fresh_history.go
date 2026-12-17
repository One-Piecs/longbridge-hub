package hub

import (
 "context"
 "crypto/hmac"
 "crypto/rand"
 "crypto/sha256"
 "encoding/hex"
 "errors"
 "fmt"
 "net/http"
 "net/url"
)

const FreshHistoryContract = "vendor-observation-v1"

// FreshHistoryObservation attests one vendor call, not time coverage,
// completeness, finality or the caller's local recovery generation.
type FreshHistoryObservation struct {
 Contract string `json:"contract"`
 Scope string `json:"scope"`
 RequestID string `json:"requestId"`
 StartedAt int64 `json:"startedAtMs"`
 CompletedAt int64 `json:"completedAtMs"`
}

func freshHistoryEligible(o HistoryKlineOptions)bool{
 return (o.Period==Period1m||o.Period==Period5m)&&o.Adjust==AdjustNone&&
  (o.Session==SessionAll||o.Session==SessionIntraday)&&MustDetectMarket(o.Symbol)==MarketUS
}

// A process-local opaque token. It is not a bearer credential or a
// persistent identifier and cannot disclose the account namespace.
func(g *MarketGateway) freshHistoryScope(ctx context.Context,o HistoryKlineOptions)(string,bool){
 if !freshHistoryEligible(o){return "",false}
 // Only implementations explicitly providing a local profile may authorize
 // the opt-in capability. Never let the legacy Meta fallback issue wire I/O.
 if _,ok:=g.upstream.(interface{CachedPersistentMeta()(UpstreamMeta,bool)});!ok{return "",false}
 k,epoch,ok:=g.persistentKeyWithMeta(ctx,o.Symbol,o.Period,o.Adjust,o.Session,true,false)
 if !ok{return "",false}
 g.freshHistoryKeyOnce.Do(func(){_,_=rand.Read(g.freshHistoryKey[:])})
 mac:=hmac.New(sha256.New,g.freshHistoryKey[:])
 fmt.Fprintf(mac,"%s|%d|%s|%s|%s|%s",k.Namespace,epoch,k.Symbol,k.Period,k.Adjust,k.Session)
 return hex.EncodeToString(mac.Sum(nil)),true
}

func(g *MarketGateway) freshHistoryScopeCurrent(ctx context.Context,o HistoryKlineOptions,scope string)bool{
 current,ok:=g.freshHistoryScope(ctx,o)
 return ctx.Err()==nil&&ok&&hmac.Equal([]byte(current),[]byte(scope))
}

func validFreshHistoryRequestID(id string)bool{
 if len(id)<16||len(id)>64||len(id)%2!=0{return false}
 _,err:=hex.DecodeString(id)
 return err==nil
}

func parseFreshHistoryQuery(q url.Values)(bool,error){
 f,hasFresh:=q["fresh"]
 c,hasContract:=q["freshContract"]
 _,hasScope:=q["scope"]
 _,hasID:=q["requestId"]
 if !hasFresh&&!hasContract&&!hasScope&&!hasID{return false,nil}
 if hasFresh&&len(f)==1&&f[0]=="0"&&!hasContract&&!hasScope&&!hasID{return false,nil}
 if len(f)!=1||f[0]!="1"||len(c)!=1||c[0]!=FreshHistoryContract||len(q["scope"])!=1||len(q.Get("scope"))!=64||len(q["requestId"])!=1||!validFreshHistoryRequestID(q.Get("requestId")){
  return false,NewHubError(400,"INVALID_FRESH_HISTORY_CONTRACT","fresh history requires fresh=1, supported freshContract, scope and hex requestId")
 }
 return true,nil
}

func(s *HubServer) handleCacheCapabilities(w http.ResponseWriter,r *http.Request,headOnly bool){
 q:=r.URL.Query()
 symbol,err:=NormalizeSymbol(q.Get("symbol"));if err!=nil{s.handleRouteError(w,err);return}
 market,err:=DetectMarket(symbol);if err!=nil{s.handleRouteError(w,err);return}
 period,err:=ParsePeriod(q.Get("period"),Period1m);if err!=nil{s.handleRouteError(w,err);return}
 adjust,err:=ParseAdjustMode(q.Get("adjust"));if err!=nil{s.handleRouteError(w,err);return}
 session,err:=ParseSessionMode(q.Get("session"),market);if err!=nil{s.handleRouteError(w,err);return}
 opts:=HistoryKlineOptions{Symbol:symbol,Period:period,Adjust:adjust,Session:session}
 scope,ready:=s.gateway.freshHistoryScope(r.Context(),opts)
 // Advertise protocol support separately from scope readiness. No implicit
 // profile refresh; readiness is not a promise that any seed is cached.
 s.writeJSON(w,http.StatusOK,map[string]any{"freshHistoryContract":FreshHistoryContract,"cacheSeedContract":CacheSeedContract,"ready":ready,"scope":scope,"symbol":symbol,"period":period,"adjust":adjust,"session":session},headOnly)
}

// Explicit fresh history is intentionally not coalesced. Joining an older
// wire observation could predate a caller's recovery cut. It uses the same
// bounded history scheduler and quota guard as the ordinary path.
func(g *MarketGateway) GetFreshHistoryCandlesticks(ctx context.Context,o HistoryKlineOptions,scope,requestID string)([]NormalizedCandlestick,FreshHistoryObservation,error){
 var observation FreshHistoryObservation
 if !freshHistoryEligible(o)||o.Mode!="offset"||o.Datetime==""||o.Forward||o.Count<1||o.Count>1000||!validFreshHistoryRequestID(requestID){
  return nil,observation,NewHubError(400,"UNSUPPORTED_FRESH_HISTORY","fresh history pilot requires native raw US 1m/5m backward offset, explicit datetime and count")
 }
 if err:=ctx.Err();err!=nil{return nil,observation,err}
 if !g.freshHistoryScopeCurrent(ctx,o,scope){return nil,observation,changedCandleScope()}
 g.histMu.Lock()
 unsupported:=g.historyUnsupportedUntil.After(g.now())
 g.histMu.Unlock()
 if unsupported{return nil,observation,NewUpstreamHubError(503,"HISTORY_QUOTA_EXCEEDED","Longbridge historical candlestick quota unavailable (cached 301607 guard)",301607)}
 priority:=o.Priority;if priority==""{priority=PriorityHigh}
 // This is a compare/revocation cut, not permission to certify continuity.
 cut:=g.captureRejectedPage(ctx,o.Symbol,o.Period,o.Adjust,o.Session)
 type wireResult struct{rows []NormalizedCandlestick;started,completed int64}
 result,err:=ScheduleTyped(g.Limiter,ctx,priority,"history_candlesticks",func(inner context.Context)(wireResult,error){
  if !g.freshHistoryScopeCurrent(inner,o,scope){return wireResult{},changedCandleScope()}
  started:=g.now().UnixMilli()
  got,err:=g.upstream.HistoryCandlesticksByOffset(inner,o.Symbol,o.Period,o.Adjust,false,o.Datetime,o.Count,o.Session)
  return wireResult{got,started,g.now().UnixMilli()},err
 })
 rows:=result.rows
 observation.StartedAt,observation.CompletedAt=result.started,result.completed
 if ctx.Err()!=nil{return nil,FreshHistoryObservation{},ctx.Err()}
 if !g.freshHistoryScopeCurrent(ctx,o,scope){return nil,FreshHistoryObservation{},changedCandleScope()}
 if err==nil{
  rows=sortCandlesCopy(rows)
  if len(rows)>o.Count{err=NewHubError(502,"INVALID_VENDOR_CANDLES","fresh history exceeds requested count")}
  for i,b:=range rows{
   if !eligibleDiskRow(b,o.Session)||(i>0&&b.Time<=rows[i-1].Time){err=NewHubError(502,"INVALID_VENDOR_CANDLES","invalid fresh history row identity or value");break}
  }
 }
 g.rejectVendorPage(ctx,o.Symbol,o.Period,o.Adjust,o.Session,cut,err)
 if err!=nil{
  if hubErr,ok:=errors.AsType[*HubError](err);ok&&hubErr.IsLimitZeroQuotaExceeded(){
   g.histMu.Lock();g.historyUnsupportedUntil=g.now().Add(historyUnsupportedTTL);g.histMu.Unlock()
  }
  return nil,FreshHistoryObservation{},err
 }
 // No write of rows/proof, no fallback. A genuine conflict may revoke old
 // proof. Empty/short pages are observations, never completeness evidence.
 g.compareFreshPage(ctx,freshCandleResult{cut:cut,wireRows:rows})
 if !g.freshHistoryScopeCurrent(ctx,o,scope){return nil,FreshHistoryObservation{},changedCandleScope()}
 observation.Contract=FreshHistoryContract
 observation.Scope=scope
 observation.RequestID=requestID
 return rows,observation,nil
}
