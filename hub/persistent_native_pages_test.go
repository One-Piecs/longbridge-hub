package hub

import (
	"context"
	"testing"
	"time"
)

func TestNativePageReplayAcrossWeekendAndPeriods(t *testing.T){
	for _,period:=range []PeriodKey{Period1m,Period5m,Period15m,Period1h,Period1d,Period1w}{
		t.Run(string(period),func(t *testing.T){
			cfg,p,now:=persistentFixture(t)
			// Exact vendor page containing gaps, with no synthetic candles.
			p.rows=denseFixture(time.Date(2026,11,20,14,30,0,0,time.UTC).Unix(),4)
			for i:=range p.rows{
				ts:=p.rows[0].Time+int64(i)*3*86400
				p.rows[i].Time=ts;p.rows[i].Timestamp=unixToISOUTC(ts)
			}
			p.respectCursor=true
			opts:=historyFixtureOpts(p,0,3,false);opts.Period=period
			ctx:=context.Background()
			g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
			want,_,err:=g.GetHistoryCandlesticks(ctx,opts)
			if err!=nil || len(want)!=4{g.Close();t.Fatalf("wire: %v",err)}
			g.Close()
			g=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
			defer g.Close()
			got,_,err:=g.GetHistoryCandlesticks(ctx,opts)
			if err!=nil || len(got)!=4 || p.history!=1 || g.persistent.pageHits.Load()!=1{t.Fatalf("replay period %v rows %d calls %d err %v health %+v",period,len(got),p.history,err,g.persistent.health())}
			for i,b:=range got{if !sameDiskBar(b,want[i]){t.Fatalf("row %d differs",i)}}
			// Other cursor or period cannot reuse this exact request proof.
			opts.Count=3
			if _,_,err=g.GetHistoryCandlesticks(ctx,opts);err!=nil || p.history!=2{t.Fatalf("different request reused %v",err)}
		})
	}
}

func TestNativePageRejectsShortAndForming(t *testing.T){
	cfg,p,now:=persistentFixture(t)
	p.respectCursor=true
	g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
	defer g.Close()
	ctx:=context.Background()
	opts:=historyFixtureOpts(p,0,3,false);opts.Period=Period5m;opts.Count=10
	for i:=0;i<2;i++{if _,_,err:=g.GetHistoryCandlesticks(ctx,opts);err!=nil{t.Fatal(err)}}
	if p.history!=2 || g.persistent.pageWrites.Load()!=0{t.Fatal("short page certified")}
	opts=historyFixtureOpts(p,0,3,false);opts.Period=Period1w
	if _,_,err:=g.GetHistoryCandlesticks(ctx,opts);err!=nil{t.Fatal(err)}
	if g.persistent.pageWrites.Load()!=0{t.Fatal("potential forming weekly bar certified")}
}

func TestNativePageRevisionInvalidatesOtherManifest(t *testing.T){
	cfg,p,now:=persistentFixture(t)
	p.respectCursor=true
	ctx:=context.Background()
	g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
	defer g.Close()
	x:=historyFixtureOpts(p,0,9,false);x.Period=Period5m
	y:=historyFixtureOpts(p,5,14,false);y.Period=Period5m
	if _,_,err:=g.GetHistoryCandlesticks(ctx,x);err!=nil{t.Fatal(err)}
	p.rows[8].Close=12
	if _,_,err:=g.GetHistoryCandlesticks(ctx,y);err!=nil{t.Fatal(err)}
	got,_,err:=g.GetHistoryCandlesticks(ctx,x)
	if err!=nil || p.history!=3 || len(got)!=10 || got[8].Close!=12{t.Fatalf("stale page %d %v",p.history,err)}
}
