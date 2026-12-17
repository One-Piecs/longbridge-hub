package hub

import (
 "context"
 "errors"
 "testing"
 "time"

 "github.com/One-Piecs/longbridge-hub/v2/hub/persistence"
)

type rejectionFixture struct {
 *persistentTestUpstream
 err error
}
func(u *rejectionFixture)Candlesticks(ctx context.Context,symbol string,period PeriodKey,n int,adjust AdjustMode,session SessionMode)([]NormalizedCandlestick,error){
 if u.err!=nil{u.counts=append(u.counts,n);return nil,u.err}
 return u.persistentTestUpstream.Candlesticks(ctx,symbol,period,n,adjust,session)
}

func TestFreshMalformedPageRevokesBothViewsAndTTL(t *testing.T){
 cfg,p,now:=persistentFixture(t)
 u:=&rejectionFixture{persistentTestUpstream:p}
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:u,Config:cfg,Now:func()time.Time{return now}})
 defer g.Close()
 ctx:=context.Background()
 for _,session:=range []SessionMode{SessionAll,SessionIntraday}{
  if _,err:=g.GetCandlesticks(ctx,"SOXL.US",Period1m,10,AdjustNone,session,PriorityHigh);err!=nil{t.Fatal(err)}
  got,err:=g.GetCandlesticks(ctx,"SOXL.US",Period1m,10,AdjustNone,session,PriorityHigh)
  if err!=nil||got.Source!="cache"{t.Fatal("TTL not seeded",err)}
 }
 u.err=NewHubError(502,"INVALID_VENDOR_CANDLES","synthetic invalid page")
 if _,err:=g.GetFreshCandlesticks(ctx,"SOXL.US",Period1m,10,AdjustNone,SessionAll,PriorityHigh);!invalidVendorPage(err){t.Fatal("fresh error hidden",err)}
 if g.persistent.rejectedViews.Load()!=2{t.Fatal("expected both views revoked")}
 for _,session:=range []SessionMode{SessionAll,SessionIntraday}{
  k,_,ok:=g.persistentKey(ctx,"SOXL.US",Period1m,AdjustNone,session)
  if !ok{t.Fatal("unexpected unsafe")}
  r:=persistence.Range{From:p.rows[52].Time,To:p.rows[59].Time}
  snap,err:=g.persistent.store.ReadRange(ctx,k,r)
  if err!=nil||snap.Covered||len(snap.Bars)!=8{t.Fatalf("proof not revoked or rows lost: %+v %v",snap,err)}
  if _,err=g.GetCandlesticks(ctx,"SOXL.US",Period1m,10,AdjustNone,session,PriorityHigh);!invalidVendorPage(err){t.Fatal("old TTL reused",err)}
 }
}
func TestFreshTimeoutPreservesDiskAndTTL(t *testing.T){
 cfg,p,now:=persistentFixture(t);u:=&rejectionFixture{persistentTestUpstream:p}
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:u,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
 ctx:=context.Background()
 if _,err:=g.GetCandlesticks(ctx,"SOXL.US",Period1m,10,AdjustNone,SessionAll,PriorityHigh);err!=nil{t.Fatal(err)}
 u.err=context.DeadlineExceeded
 if _,err:=g.GetFreshCandlesticks(ctx,"SOXL.US",Period1m,10,AdjustNone,SessionAll,PriorityHigh);!errors.Is(err,context.DeadlineExceeded){t.Fatal(err)}
 got,err:=g.GetCandlesticks(ctx,"SOXL.US",Period1m,10,AdjustNone,SessionAll,PriorityHigh)
 if err!=nil||got.Source!="cache"||g.persistent.rejectedViews.Load()!=0{t.Fatal("timeout revoked valid cache",err)}
 k,_,ok:=g.persistentKey(ctx,"SOXL.US",Period1m,AdjustNone,SessionAll)
 if !ok{t.Fatal("scope")}
 snap,err:=g.persistent.store.ReadRange(ctx,k,persistence.Range{From:p.rows[52].Time,To:p.rows[59].Time})
 if err!=nil||!snap.Covered{t.Fatal("timeout revoked proof",err)}
}
func TestTailErrorDoesNotRetryFullPage(t *testing.T){
 cfg,p,now:=persistentFixture(t);u:=&rejectionFixture{persistentTestUpstream:p}
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:u,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
 ctx:=context.Background()
 if _,err:=g.GetCandlesticks(ctx,"SOXL.US",Period1m,60,AdjustNone,SessionAll,PriorityHigh);err!=nil{t.Fatal(err)}
 now=now.Add(4*time.Second)
 u.err=NewHubError(429,"LIMIT","synthetic rate limit")
 before:=len(p.counts)
 if _,err:=g.GetCandlesticks(ctx,"SOXL.US",Period1m,40,AdjustNone,SessionAll,PriorityHigh);err==nil{t.Fatal("wire error masked")}
 if len(p.counts)!=before+1||p.counts[before]!=20{t.Fatalf("tail retried full: %v",p.counts)}
}
func TestTTLVersionOldKeyUnreachable(t *testing.T){
 cfg,p,now:=persistentFixture(t)
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
 key,slot,version,ok:=g.candleTTLKey(context.Background(),"base","SOXL.US",Period1m,AdjustNone,SessionAll)
 if !ok||slot==nil{t.Fatal("slot")}
 slot.bump()
 g.klineCache.Set(key,p.rows[:1],time.Minute)
 next,_,v,ok:=g.candleTTLKey(context.Background(),"base","SOXL.US",Period1m,AdjustNone,SessionAll)
 if !ok||v==version||next==key{t.Fatal("version not fenced")}
 if _,hit:=g.klineCache.Get(next);hit{t.Fatal("stale cache key hit")}
}
