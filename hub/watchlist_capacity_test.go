package hub

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"
)

func capacitySymbols(n int)[]string{
	rows:=make([]string,n)
	for i:=range rows{rows[i]=fmt.Sprintf("MOCK%04d.US",i)}
	return rows
}
func capacityQuoteRequest(t *testing.T,symbols []string)map[string]json.RawMessage{
	t.Helper()
	raw,err:=json.Marshal(symbols)
	if err!=nil{t.Fatal(err)}
	return map[string]json.RawMessage{"symbols":raw,"channels":json.RawMessage(`["quote"]`)}
}

func TestWatchlistCapacityAndSharedQuota(t *testing.T){
	for _,n:=range []int{100,300,480,500}{
		t.Run(fmt.Sprint(n),func(t *testing.T){
			up:=&stubSubUpstream{}
			limiter:=newTestLimiter()
			defer limiter.Close()
			h:=NewSubscriptionHub(SubscriptionHubOptions{Upstream:up,Limiter:limiter,UnifiedUSSessions:true})
			defer h.Close()
			a,b:=h.RegisterClient(newFakeSocket()),h.RegisterClient(newFakeSocket())
			syms:=capacitySymbols(n)
			want:=min(n,480)
			if err:=h.handleSubscribe(t.Context(),a,capacityQuoteRequest(t,syms[:want]));err!=nil{t.Fatal(err)}
			if err:=h.handleSubscribe(t.Context(),b,capacityQuoteRequest(t,syms[:want]));err!=nil{t.Fatal(err)}
			for _,p:=range []string{"1m","5m","15m"}{
				req:=map[string]json.RawMessage{"symbol":json.RawMessage(`"MOCK0000.US"`),"period":json.RawMessage(`"`+p+`"`),"session":json.RawMessage(`"all"`)}
				if err:=h.handleSubscribeCandlesticks(t.Context(),a,req);err!=nil{t.Fatal(err)}
			}
			if n>480{
				if err:=h.handleSubscribe(t.Context(),a,capacityQuoteRequest(t,syms[480:]));err==nil{t.Fatal("global quota exceeded")}
			}
			stats:=h.Stats()
			if stats.UniqueSymbols!=want||stats.MarketSubscriptions!=want||stats.CandlestickSubscriptions!=3||stats.LiveQuoteSnapshots!=want{
				t.Fatalf("capacity stats=%+v",stats)
			}
			up.mu.Lock()
			calls:=up.subscribeCalls
			up.mu.Unlock()
			if calls!=1{t.Fatalf("duplicate/rejected subscription reached wire: %d",calls)}
		})
	}
}

type capacityRefreshUpstream struct{
	stubSubUpstream
	muRefresh sync.Mutex
	batches [][]string
}
func(u *capacityRefreshUpstream)Quote(ctx context.Context,syms []string)([]NormalizedQuote,error){
	u.muRefresh.Lock()
	u.batches=append(u.batches,append([]string(nil),syms...))
	u.muRefresh.Unlock()
	return u.stubSubUpstream.Quote(ctx,syms)
}
func TestWatchlistRefreshBudgetAndFairness(t *testing.T){
	up:=&capacityRefreshUpstream{}
	limiter:=newTestLimiter()
	defer limiter.Close()
	var clockMu sync.Mutex
	now:=time.Unix(2000,0)
	clock:=func()time.Time{clockMu.Lock();defer clockMu.Unlock();return now}
	h:=NewSubscriptionHub(SubscriptionHubOptions{Upstream:up,Limiter:limiter,Now:clock})
	defer h.Close()
	syms:=capacitySymbols(480)
	h.mu.Lock()
	for _,sym:=range syms{h.marketSubs[sym+":quote"]=&marketSubEntry{symbol:sym,channel:ChannelQuote,refCount:1}}
	h.mu.Unlock()
	if s:=h.Stats();s.QuoteRefreshDue!=480||s.QuoteRefreshMissingSnapshots!=480{t.Fatalf("initial backlog=%+v",s)}
	for batch:=0;batch<10;batch++{
		h.mu.Lock()
		h.scheduleQuoteRefreshLocked(nil)
		h.mu.Unlock()
		deadline:=time.Now().Add(2*time.Second)
		for {
			h.mu.Lock()
			running:=h.quoteBatchRunning
			h.mu.Unlock()
			if !running{break}
			if time.Now().After(deadline){t.Fatal("refresh did not complete")}
			time.Sleep(time.Millisecond)
		}
		clockMu.Lock()
		now=now.Add(5*time.Second)
		clockMu.Unlock()
	}
	up.muRefresh.Lock()
	defer up.muRefresh.Unlock()
	if len(up.batches)!=10{t.Fatalf("batches=%d",len(up.batches))}
	seen:=map[string]bool{}
	for _,batch:=range up.batches{
		if len(batch)>50{t.Fatal("batch exceeded budget")}
		for _,sym:=range batch{
			if seen[sym]{t.Fatalf("symbol %s refreshed twice before full sweep",sym)}
			seen[sym]=true
		}
	}
	if len(seen)!=480{t.Fatalf("covered=%d",len(seen))}
	if s:=h.Stats();s.QuoteRefreshDue!=0||s.QuoteRefreshMissingSnapshots!=0{t.Fatalf("after sweep=%+v",s)}
}

type epochSeedUpstream struct{
	stubSubUpstream
	started chan struct{}
	release chan struct{}
}
func(u *epochSeedUpstream)Quote(ctx context.Context,syms []string)([]NormalizedQuote,error){
	close(u.started)
	select{case <-u.release:case <-ctx.Done():return nil,ctx.Err()}
	return u.stubSubUpstream.Quote(ctx,syms)
}
func TestQuoteSeedCannotRepopulateAfterTransportEpoch(t *testing.T){
	up:=&epochSeedUpstream{started:make(chan struct{}),release:make(chan struct{})}
	limiter:=newTestLimiter()
	defer limiter.Close()
	h:=NewSubscriptionHub(SubscriptionHubOptions{Upstream:up,Limiter:limiter})
	defer h.Close()
	c:=h.RegisterClient(newFakeSocket())
	req:=capacityQuoteRequest(t,[]string{"AAPL.US"})
	done:=make(chan error,1)
	go func(){done<-h.handleSubscribe(t.Context(),c,req)}()
	select{case <-up.started:case <-time.After(time.Second):t.Fatal("seed did not start")}
	h.handleTransportEpochChange(1)
	// Prevent the intentional next-generation refresh until after assertion.
	h.mu.Lock()
	h.lastQuoteBatch=h.now()
	h.mu.Unlock()
	close(up.release)
	if err:=<-done;err!=nil{t.Fatal(err)}
	if _,ok:=h.GetLiveQuote("AAPL.US");ok{t.Fatal("old transport seed revived")}
}

func TestCandleAuditBacklogVisible(t *testing.T){
	up:=&stubSubUpstream{}
	limiter:=newTestLimiter()
	defer limiter.Close()
	now:=time.Unix(2000,0)
	h:=NewSubscriptionHub(SubscriptionHubOptions{Upstream:up,Limiter:limiter,UnifiedUSSessions:true,Now:func()time.Time{return now}})
	defer h.Close()
	h.mu.Lock()
	for _,sym:=range capacitySymbols(30){
		key:=sym+":1m"
		h.candleSubs[key]=&candleSubEntry{symbol:sym,period:Period1m,session:SessionAll,refCount:1,lastActivity:now,lastAudit:now.Add(-2*time.Minute)}
		h.liveCandles[key]=&liveCandleEntry{session:SessionAll}
	}
	h.mu.Unlock()
	if s:=h.Stats();s.CandleAuditDue!=30||s.CandleAuditOldestAttemptMs!=120_000{t.Fatalf("audit backlog=%+v",s)}
}
