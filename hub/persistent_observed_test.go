package hub

import (
 "context"
 "testing"
 "time"
)

func TestFreshSuccessRevokesOnlyContradictedViews(t *testing.T){
 cfg,p,now:=persistentFixture(t);p.respectCursor=true
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
 ctx:=context.Background()
 all:=historyFixtureOpts(p,42,59,false);rth:=all;rth.Session=SessionIntraday
 for _,opts:=range []HistoryKlineOptions{all,rth}{if _,_,err:=g.GetHistoryCandlesticks(ctx,opts);err!=nil{t.Fatal(err)}}
 if _,err:=g.GetFreshCandlesticks(ctx,"SOXL.US",Period1m,20,AdjustNone,SessionAll,PriorityHigh);err!=nil{t.Fatal(err)}
 if g.persistent.divergentViews.Load()!=0{t.Fatal("identical fresh revoked")}
 p.rows[50].Close=12
 got,err:=g.GetFreshCandlesticks(ctx,"SOXL.US",Period1m,20,AdjustNone,SessionAll,PriorityHigh)
 if err!=nil||got.Candles[8].Close!=12{t.Fatal("fresh data changed",err)}
 if g.persistent.divergentViews.Load()!=2{t.Fatal("both stale views not revoked")}
 for _,opts:=range []HistoryKlineOptions{all,rth}{
  rows,_,err:=g.GetHistoryCandlesticks(ctx,opts)
  if err!=nil||len(rows)!=18||rows[8].Close!=12{t.Fatal("old closed row returned",err)}
 }
 if p.history<3{t.Fatal("no historical revalidation")}
}

func TestOrdinaryFullHistoryRevisionRevokesOtherView(t *testing.T){
 cfg,p,now:=persistentFixture(t);p.respectCursor=true
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
 ctx:=context.Background()
 rth:=historyFixtureOpts(p,0,9,false);rth.Session=SessionIntraday
 if _,_,err:=g.GetHistoryCandlesticks(ctx,rth);err!=nil{t.Fatal(err)}
 p.rows[4].Volume++
 all:=rth;all.Session=SessionAll
 if _,_,err:=g.GetHistoryCandlesticks(ctx,all);err!=nil{t.Fatal(err)}
 before:=p.history
 got,_,err:=g.GetHistoryCandlesticks(ctx,rth)
 if err!=nil||got[4].Volume!=p.rows[4].Volume||p.history!=before+1{t.Fatal("ordinary revision not revalidated",err)}
}

func TestFreshFormingBarDoesNotRevokeClosedProof(t *testing.T){
 cfg,p,now:=persistentFixture(t);p.respectCursor=true
 g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}});defer g.Close()
 ctx:=context.Background()
 opts:=historyFixtureOpts(p,42,59,false)
 if _,_,err:=g.GetHistoryCandlesticks(ctx,opts);err!=nil{t.Fatal(err)}
 p.rows[61].Close=12
 if _,err:=g.GetFreshCandlesticks(ctx,"SOXL.US",Period1m,20,AdjustNone,SessionAll,PriorityHigh);err!=nil{t.Fatal(err)}
 if g.persistent.divergentViews.Load()!=0{t.Fatal("forming row triggered revoke")}
 before:=p.history
 if _,_,err:=g.GetHistoryCandlesticks(ctx,opts);err!=nil||p.history!=before{t.Fatal("closed proof lost",err)}
}
