package hub

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func waitSharedRecovery(t *testing.T, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(3*time.Second)
	for !ready() {
		if time.Now().After(deadline) { t.Fatal("shared request did not reach barrier") }
		time.Sleep(time.Millisecond)
	}
}

type recoveryCoordinatorUpstream struct {
	stubSubUpstream
	calls atomic.Int32
	started chan int
	release chan struct{}
}

func(u *recoveryCoordinatorUpstream) Candlesticks(ctx context.Context, _ string, _ PeriodKey, count int, _ AdjustMode, _ SessionMode)([]NormalizedCandlestick,error){
	u.calls.Add(1)
	select{case u.started<-count:case <-ctx.Done():return nil,ctx.Err()}
	select{case <-u.release:case <-ctx.Done():return nil,ctx.Err()}
	rows:=make([]NormalizedCandlestick,count)
	for i:=range rows{rows[i]=auditBar(int64(600+i*60),100+float64(i),TradeSessionPre)}
	return rows,nil
}

func TestSharedFreshCandleRecoveryAcrossClientCounts(t *testing.T){
	up:=&recoveryCoordinatorUpstream{started:make(chan int,8),release:make(chan struct{})}
	g:=NewMarketGateway(MarketGatewayOptions{Upstream:up,Config:makeTestConfig("test")})
	defer g.Close()
	ctx,cancel:=context.WithTimeout(t.Context(),5*time.Second)
	defer cancel()
	type response struct{result KlineResult;err error}
	a,b:=make(chan response,1),make(chan response,1)
	request:=func(n int,out chan response){
		r,err:=g.GetFreshCandlesticks(ctx,"AAPL.US",Period1m,n,AdjustNone,SessionAll,PriorityHigh)
		out<-response{r,err}
	}
	go request(5,a)
	select{case n:=<-up.started:if n!=20{t.Fatalf("wire count %d",n)};case <-ctx.Done():t.Fatal(ctx.Err())}
	go request(20,b)
	waitSharedRecovery(t,func()bool{
		sf:=g.freshCandles.sf
		sf.mu.Lock();defer sf.mu.Unlock()
		for _,c:=range sf.inflight{if c.waiters==2{return true}}
		return false
	})
	close(up.release)
	r1,r2:=<-a,<-b
	if r1.err!=nil||r2.err!=nil||len(r1.result.Candles)!=5||len(r2.result.Candles)!=20||!r2.result.Coalesced||up.calls.Load()!=1{
		t.Fatalf("results=%+v %+v calls=%d",r1,r2,up.calls.Load())
	}
	if r1.result.Candles[0].Time!=r2.result.Candles[15].Time{t.Fatal("not the requested tail")}
	// Completed requests are not cached as fresh; RTH is a distinct key.
	if _,err:=g.GetFreshCandlesticks(ctx,"AAPL.US",Period1m,5,AdjustNone,SessionAll,PriorityHigh);err!=nil{t.Fatal(err)}
	if _,err:=g.GetFreshCandlesticks(ctx,"AAPL.US",Period1m,5,AdjustNone,SessionIntraday,PriorityHigh);err!=nil{t.Fatal(err)}
	if up.calls.Load()!=3{t.Fatalf("fresh or session boundary reused result: %d",up.calls.Load())}
	if n:=<-up.started;n!=20{t.Fatalf("second ETH wire count %d",n)}
	if n:=<-up.started;n!=5{t.Fatalf("RTH wire count %d",n)}
}

func TestSharedCandleAuditRejectsFetchBeforeRepairCut(t *testing.T){
	up:=&recoveryCoordinatorUpstream{started:make(chan int,2),release:make(chan struct{})}
	cfg:=makeTestConfig("test");cfg.UnifiedUSSessions=true
	g:=NewMarketGateway(MarketGatewayOptions{Upstream:up,Config:cfg,Now:func()time.Time{return time.Unix(3000,0)}})
	defer g.Close()
	ctx,cancel:=context.WithTimeout(t.Context(),5*time.Second)
	defer cancel()
	h:=g.Subscriptions
	key:="AAPL.US:1m"
	h.mu.Lock()
	h.candleSubs[key]=&candleSubEntry{symbol:"AAPL.US",period:Period1m,session:SessionAll,refCount:1}
	h.liveCandles[key]=&liveCandleEntry{session:SessionAll,bars:[]NormalizedCandlestick{auditBar(600,99,TradeSessionPre)}}
	h.mu.Unlock()
	client:=make(chan error,1)
	go func(){_,err:=g.GetFreshCandlesticks(ctx,"AAPL.US",Period1m,5,AdjustNone,SessionAll,PriorityHigh);client<-err}()
	select{case <-up.started:case <-ctx.Done():t.Fatal(ctx.Err())}
	done:=make(chan struct{})
	go func(){h.auditOneCandleSeries();close(done)}()
	waitSharedRecovery(t,func()bool{
		sf:=g.freshCandles.sf
		sf.mu.Lock();defer sf.mu.Unlock()
		for _,c:=range sf.inflight{if c.waiters==2{return true}}
		return false
	})
	close(up.release)
	if err:=<-client;err!=nil{t.Fatal(err)}
	<-done
	stats:=h.Stats()
	if up.calls.Load()!=1||stats.CandleAuditFailures!=1||stats.CandleAuditMismatches!=0{
		t.Fatalf("pre-cut audit applied or duplicated: %+v calls=%d",stats,up.calls.Load())
	}
}

func TestSharedQuoteRefreshAndHTTPBatch(t *testing.T){
	up:=&mockServerUpstream{}
	g:=NewMarketGateway(MarketGatewayOptions{Upstream:up,Config:makeTestConfig("test")})
	defer g.Close()
	ctx,cancel:=context.WithTimeout(t.Context(),5*time.Second)
	defer cancel()
	b:=g.quoteBatcher
	// A manual flush makes the overlapping-window test deterministic.
	b.window=time.Hour
	h:=g.Subscriptions
	sub:=&marketSubEntry{symbol:"AAPL.US",channel:ChannelQuote,refCount:1,quoteRefreshing:true,lastQuoteAttempt:time.Now()}
	h.mu.Lock()
	h.marketSubs["AAPL.US:quote"]=sub
	h.quoteBatchRunning=true
	h.mu.Unlock()
	done:=make(chan struct{})
	go func(){h.refreshQuoteBatch([]*marketSubEntry{sub},map[string]uint64{"AAPL.US":0});close(done)}()
	httpDone:=make(chan error,1)
	go func(){
		r,err:=g.GetFreshQuotes(ctx,[]string{"AAPL.US","700.HK"},PriorityHigh)
		if err==nil&&(!r.Fresh||!r.Coalesced||len(r.Quotes)!=2){err=errors.New("incorrect shared HTTP result")}
		httpDone<-err
	}()
	waitSharedRecovery(t,func()bool{b.mu.Lock();defer b.mu.Unlock();return len(b.pending)==2})
	b.mu.Lock();b.timer.Stop();b.mu.Unlock()
	b.flush()
	if err:=<-httpDone;err!=nil{t.Fatal(err)}
	<-done
	if _,ok:=h.GetLiveQuote("AAPL.US");!ok||up.quoteCalls.Load()!=1{t.Fatalf("refresh not shared, calls=%d",up.quoteCalls.Load())}
}

func TestSharedBatchCancelsWhenLastWaiterLeaves(t *testing.T){
	limiter:=newTestLimiter()
	defer limiter.Close()
	started,stopped:=make(chan struct{}),make(chan struct{})
	b:=NewSymbolBatcher(SymbolBatcherOptions[string]{
		Window:time.Millisecond,Limiter:limiter,Label:"quote",KeyOf:func(s string)string{return s},
		FetchBatch:func(ctx context.Context,_ []string)([]string,error){close(started);<-ctx.Done();close(stopped);return nil,ctx.Err()},
	})
	defer b.Close()
	ctx,cancel:=context.WithCancel(t.Context())
	defer cancel()
	done:=make(chan error,1)
	go func(){_,err:=b.Request(ctx,[]string{"AAPL.US"},PriorityHigh);done<-err}()
	select{case <-started:case <-time.After(3*time.Second):t.Fatal("batch did not start")}
	cancel()
	if err:=<-done;!errors.Is(err,context.Canceled){t.Fatal(err)}
	select{case <-stopped:case <-time.After(3*time.Second):t.Fatal("orphaned wire work")}
}
