package hub

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

type persistentTestUpstream struct {
	mockServerUpstream
	rows []NormalizedCandlestick
	counts []int
	history int
	historyCounts []int
	respectCursor bool
}

func(p *persistentTestUpstream) Candlesticks(_ context.Context,_ string,_ PeriodKey,n int,_ AdjustMode,_ SessionMode)([]NormalizedCandlestick,error) {
	p.counts=append(p.counts,n)
	return sortCandlesCopy(p.rows[max(0,len(p.rows)-n):]),nil
}

func(p *persistentTestUpstream) HistoryCandlesticksByOffset(_ context.Context,_ string,_ PeriodKey,_ AdjustMode,forward bool,datetime string,n int,_ SessionMode)([]NormalizedCandlestick,error) {
	p.history++
	p.historyCounts=append(p.historyCounts,n)
	if !p.respectCursor { return sortCandlesCopy(p.rows[:min(n,len(p.rows))]),nil }
	at,err:=time.ParseInLocation("2006-01-02 15:04",datetime,tzNewYork)
	if err!=nil { return nil,err }
	var out []NormalizedCandlestick
	for _,b:=range p.rows { if (forward && b.Time>=at.Unix()) || (!forward && b.Time<=at.Unix()) { out=append(out,b) } }
	if forward { return sortCandlesCopy(out[:min(n,len(out))]),nil }
	return sortCandlesCopy(out[max(0,len(out)-n):]),nil
}

func denseFixture(start int64,n int) []NormalizedCandlestick {
	out:=make([]NormalizedCandlestick,n)
	for i:=range out {
		ts:=start+int64(i)*60
		out[i]=NormalizedCandlestick{Time:ts,Timestamp:unixToISOUTC(ts),Session:TradeSessionIntraday,Open:10,High:12,Low:9,Close:11,Volume:100}
	}
	return out
}

func persistentFixture(t *testing.T)(HubConfig,*persistentTestUpstream,time.Time) {
	t.Helper()
	now:=time.Date(2026,12,15,17,0,0,0,time.UTC)
	cfg:=DefaultConfig("")
	cfg.PersistenceEnabled=true
	cfg.PersistencePath=filepath.Join(t.TempDir(),"market.db")
	cfg.HistoryCursorContract=HistoryContractDeclaredProbed
	cfg.RatePerSec=50
	cfg.RateBurst=50
	p:=&persistentTestUpstream{}
	p.meta=UpstreamMeta{Ready:true,Status:"connected",MemberID:new(int64(7)),QuoteLevel:"test"}
	p.rows=denseFixture(now.Unix()-62*60,62)
	return cfg,p,now
}

func TestPersistentLatestRestartTail(t *testing.T) {
	cfg,p,now:=persistentFixture(t)
	ctx:=context.Background()
	g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
	if _,err:=g.GetCandlesticks(ctx,"SOXL.US",Period1m,60,AdjustNone,SessionAll,PriorityHigh);err!=nil { t.Fatal(err) }
	g.Close()
	now=now.Add(3*time.Minute)
	p.rows=denseFixture(p.rows[0].Time,65)
	g=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
	defer g.Close()
	got,err:=g.GetCandlesticks(ctx,"SOXL.US",Period1m,60,AdjustNone,SessionAll,PriorityHigh)
	if err!=nil || len(got.Candles)!=60 || got.Candles[59].Time!=p.rows[64].Time { t.Fatalf("result: %v %v",len(got.Candles),err) }
	if len(p.counts)!=2 || p.counts[0]!=60 || p.counts[1]!=20 || g.persistent.merges.Load()!=1 { t.Fatalf("counts %v health %+v",p.counts,g.persistent.health()) }
	if _,err=g.GetFreshCandlesticks(ctx,"SOXL.US",Period1m,60,AdjustNone,SessionAll,PriorityHigh);err!=nil { t.Fatal(err) }
	if p.counts[len(p.counts)-1]!=60 { t.Fatalf("fresh did not bypass: %v",p.counts) }
}

func TestPersistentHistoryAndAccountIsolation(t *testing.T) {
	cfg,p,now:=persistentFixture(t)
	ctx:=context.Background()
	p.rows=p.rows[:10]
	opts:=HistoryKlineOptions{Symbol:"SOXL.US",Period:Period1m,Adjust:AdjustNone,Session:SessionAll,Mode:"offset",Datetime:time.Unix(p.rows[9].Time,0).In(tzNewYork).Format("2006-01-02 15:04"),Count:10}
	g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
	if _,_,err:=g.GetHistoryCandlesticks(ctx,opts);err!=nil { t.Fatal(err) }
	g.Close()
	g=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
	defer g.Close()
	rows,_,err:=g.GetHistoryCandlesticks(ctx,opts)
	if err!=nil || len(rows)!=10 || p.history!=1 { t.Fatalf("cache miss: %d %d %v",len(rows),p.history,err) }
	p.meta.MemberID=new(int64(8))
	if _,_,err=g.GetHistoryCandlesticks(ctx,opts);err!=nil || p.history!=2 { t.Fatalf("account leak: %d %v",p.history,err) }
}

func TestPersistentTailRejectsGapRevisionAndSession(t *testing.T) {
	old:=denseFixture(6000,40)
	tail:=denseFixture(6000+30*60,20)
	if rows,ok:=mergeDenseTail(old,tail,40,SessionAll);!ok || len(rows)!=40 { t.Fatal("valid overlap rejected") }
	tail[2].Close=12
	if _,ok:=mergeDenseTail(old,tail,40,SessionAll);ok { t.Fatal("revision accepted") }
	tail[2].Close=11
	tail[2].Time+=60
	if _,ok:=mergeDenseTail(old,tail,40,SessionAll);ok { t.Fatal("gap accepted") }
	tail=denseFixture(6000+30*60,20)
	tail[19].Session=TradeSessionPost
	if _,ok:=mergeDenseTail(old,tail,40,SessionAll);ok { t.Fatal("session change accepted") }
}

func TestPersistentDisabledAndBadPath(t *testing.T) {
	cfg,p,now:=persistentFixture(t)
	cfg.PersistenceEnabled=false
	g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
	if g.persistent!=nil { t.Fatal("default path enabled") }
	g.Close()
	cfg.PersistenceEnabled=true
	cfg.PersistencePath=t.TempDir()
	g=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
	defer g.Close()
	if g.persistent.health().Ready { t.Fatal("directory opened") }
	if _,err:=g.GetCandlesticks(context.Background(),"SOXL.US",Period1m,60,AdjustNone,SessionAll,PriorityHigh);err!=nil { t.Fatal(err) }
}

func historyFixtureOpts(p *persistentTestUpstream,lo,hi int,forward bool) HistoryKlineOptions {
	anchor:=p.rows[hi].Time
	if forward { anchor=p.rows[lo].Time }
	return HistoryKlineOptions{Symbol:"SOXL.US",Period:Period1m,Adjust:AdjustNone,Session:SessionAll,Mode:"offset",Datetime:time.Unix(anchor,0).In(tzNewYork).Format("2006-01-02 15:04"),Count:hi-lo+1,Forward:forward}
}

func TestPersistentHistoryExactGapAndUnion(t *testing.T) {
	for _,forward:=range []bool{false,true} {
		t.Run(map[bool]string{true:"forward",false:"backward"}[forward],func(t *testing.T){
			cfg,p,now:=persistentFixture(t)
			p.respectCursor=true
			// Start 09:20 local, crossing into RTH at 09:30 with observed
			// contiguous rows; no non-trading time is inferred.
			p.rows=denseFixture(time.Date(2026,12,15,14,20,0,0,time.UTC).Unix(),40)
			for i:=0;i<10;i++ { p.rows[i].Session=TradeSessionPre }
			g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
			ctx:=context.Background()
			for _,span:=range [][2]int{{0,9},{15,24},{25,39}} {
				if _,_,err:=g.GetHistoryCandlesticks(ctx,historyFixtureOpts(p,span[0],span[1],forward));err!=nil { t.Fatal(err) }
			}
			g.Close()
			g=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
			defer g.Close()
			got,_,err:=g.GetHistoryCandlesticks(ctx,historyFixtureOpts(p,0,39,forward))
			if err!=nil || len(got)!=40 || g.persistent.gapFills.Load()!=1 || p.historyCounts[len(p.historyCounts)-1]!=7 { t.Fatalf("gap fill: %d %v calls=%v",len(got),err,p.historyCounts) }
			for i,b:=range got { if !sameDiskBar(b,p.rows[i]) { t.Fatalf("row %d mismatch",i) } }
			calls:=p.history
			if _,_,err=g.GetHistoryCandlesticks(ctx,historyFixtureOpts(p,0,39,forward));err!=nil || p.history!=calls { t.Fatalf("merged proof not reused: %v %v",err,p.historyCounts) }
		})
	}
}

func TestPersistentHistoryGapOverlapRevisionFallsBack(t *testing.T) {
	cfg,p,now:=persistentFixture(t)
	p.respectCursor=true
	g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
	defer g.Close()
	ctx:=context.Background()
	for _,span:=range [][2]int{{0,9},{15,29}} {
		if _,_,err:=g.GetHistoryCandlesticks(ctx,historyFixtureOpts(p,span[0],span[1],false));err!=nil { t.Fatal(err) }
	}
	p.rows[9].Close=12
	got,_,err:=g.GetHistoryCandlesticks(ctx,historyFixtureOpts(p,0,29,false))
	if err!=nil || len(got)!=30 || got[9].Close!=12 || g.persistent.gapFills.Load()!=0 { t.Fatalf("stale merge: %v %v",got,err) }
	if p.history!=4 || p.historyCounts[2]!=7 || p.historyCounts[3]!=30 { t.Fatalf("fallback calls %v",p.historyCounts) }
}

func TestPersistentHistoryDisjointCoverageUnionNoWire(t *testing.T) {
	cfg,p,now:=persistentFixture(t)
	p.respectCursor=true
	g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
	defer g.Close()
	ctx:=context.Background()
	for _,span:=range [][2]int{{0,9},{10,19}} {
		if _,_,err:=g.GetHistoryCandlesticks(ctx,historyFixtureOpts(p,span[0],span[1],false));err!=nil { t.Fatal(err) }
	}
	got,_,err:=g.GetHistoryCandlesticks(ctx,historyFixtureOpts(p,0,19,false))
	if err!=nil || len(got)!=20 || p.history!=2 { t.Fatalf("union: %d %v calls=%v",len(got),err,p.historyCounts) }
}
