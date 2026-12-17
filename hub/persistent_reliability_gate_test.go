package hub

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v2/hub/persistence"
)

func TestPersistentClosedStoreFailsOpen(t *testing.T){
	cfg,p,now:=persistentFixture(t)
	p.respectCursor=true
	ctx:=context.Background()
	g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
	defer g.Close()
	opts:=historyFixtureOpts(p,0,9,false)
	if _,_,err:=g.GetHistoryCandlesticks(ctx,opts);err!=nil{t.Fatal(err)}
	if err:=g.persistent.store.Close();err!=nil{t.Fatal(err)}
	// Inject a real store access failure rather than flipping a ready flag.
	got,_,err:=g.GetHistoryCandlesticks(ctx,opts)
	if err!=nil || !reflect.DeepEqual(got,p.rows[:10]) || p.history!=2 || g.persistent.failures.Load()==0{t.Fatalf("history fallback calls=%d err=%v",p.history,err)}
	latest,err:=g.GetCandlesticks(ctx,"SOXL.US",Period1m,30,AdjustNone,SessionAll,PriorityHigh)
	if err!=nil || !reflect.DeepEqual(latest.Candles,p.rows[len(p.rows)-30:]){t.Fatalf("latest fallback: %v",err)}
	if _,err=g.GetFreshCandlesticks(ctx,"SOXL.US",Period1m,30,AdjustNone,SessionAll,PriorityHigh);err!=nil{t.Fatal(err)}
}

func perfPercentile(samples []time.Duration,p int)time.Duration{
	slices.Sort(samples)
	return samples[(p*len(samples)+99)/100-1]
}

func TestPersistentHTTPReadLatencyGate(t *testing.T){
	if os.Getenv("LB_HUB_RUN_PERF")!="1"{t.Skip("isolated performance job only")}
	cfg,p,now:=persistentFixture(t)
	ctx:=context.Background()
	p.rows=denseFixture(now.Unix()-1002*60,1000)
	p.respectCursor=true
	g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
	defer g.Close()
	k,_,ok:=g.persistentKey(ctx,"SOXL.US",Period1m,AdjustNone,SessionAll)
	if !ok{t.Fatal("scope unavailable")}
	token,err:=g.persistent.store.BeginObservation(ctx,k)
	if err!=nil{t.Fatal(err)}
	r:=persistence.Range{From:p.rows[0].Time,To:p.rows[len(p.rows)-1].Time}
	if err=g.persistent.store.Commit(ctx,k,token,toDisk(p.rows),&persistence.Proof{Range:r,Evidence:fmt.Sprintf("dense-v1:%d",now.Unix())});err!=nil{t.Fatal(err)}
	handler:=NewHubServer(g,cfg).routesHandler()
	params:=url.Values{"symbol":{"SOXL.US"},"period":{"1m"},"adjust":{"none"},"session":{"all"},"mode":{"offset"},"contract":{"strict-v1"},"count":{"1000"},"datetime":{time.Unix(r.To,0).In(tzNewYork).Format("2006-01-02T15:04:00")}}
	path:="/v1/kline/history?"+params.Encode()
	var samples []time.Duration
	var baseline []byte
	for i:=0;i<45;i++{
		req:=httptest.NewRequest(http.MethodGet,path,nil)
		rec:=httptest.NewRecorder()
		start:=time.Now()
		handler.ServeHTTP(rec,req)
		elapsed:=time.Since(start)
		if rec.Code!=200{t.Fatalf("HTTP %d %s",rec.Code,rec.Body.String())}
		if i==0{
			baseline=append([]byte(nil),rec.Body.Bytes()...)
			var response struct{Candles []NormalizedCandlestick}
			if err:=json.Unmarshal(baseline,&response);err!=nil || !reflect.DeepEqual(response.Candles,p.rows){t.Fatalf("HTTP data mismatch: %v",err)}
		}else if !reflect.DeepEqual(baseline,rec.Body.Bytes()){t.Fatal("cached response bytes changed")}
		if i>=5{samples=append(samples,elapsed)}
	}
	if p.history!=0{t.Fatalf("hot reads used %d upstream history requests",p.history)}
	p95:=perfPercentile(samples,95)
	t.Logf("GATE history_http_handler rows=1000 samples=%d p95=%s limit=20ms upstream_history=%d",len(samples),p95,p.history)
	if p95>20*time.Millisecond{t.Errorf("HTTP handler p95 %s > 20ms",p95)}
}

// Establish actual local subscriptions against the stub upstream, rather than
// just populating maps. Exercise the normal listener and live ring path while
// a separate worker performs 480 durable transactions. No network RTT claim.
func runPersistentPushLoad(t *testing.T,enabled bool)(time.Duration,int){
	t.Helper()
	cfg,_,now:=persistentFixture(t)
	cfg.PersistenceEnabled=enabled
	cfg.UnifiedUSSessions=false // no real audit schedule in synthetic load
	cfg.RatePerSec=10000
	cfg.RateBurst=10000
	up:=&stubSubUpstream{}
	g:=NewMarketGateway(MarketGatewayOptions{Upstream:up,Config:cfg,Now:func()time.Time{return now}})
	defer g.Close()
	ctx,cancel:=context.WithTimeout(context.Background(),45*time.Second)
	defer cancel()
	h:=g.Subscriptions
	client:=h.RegisterClient(newFakeSocket())
	const symbols=480
	names:=make([]string,symbols)
	for i:=range names{
		names[i]=fmt.Sprintf("T%03d.US",i)
		req:=map[string]json.RawMessage{"symbol":json.RawMessage(fmt.Sprintf("%q",names[i])),"period":json.RawMessage(`"1m"`),"session":json.RawMessage(`"all"`)}
		if err:=h.handleSubscribeCandlesticks(ctx,client,req);err!=nil{t.Fatalf("subscribe %s: %v",names[i],err)}
	}
	if h.Stats().UniqueSymbols!=symbols || h.Stats().LiveCandleSeries!=symbols{t.Fatalf("subscription state %+v",h.Stats())}
	up.mu.Lock()
	n:=up.subCandleCalls
	up.mu.Unlock()
	if n!=symbols{t.Fatalf("wire seed count %d",n)}
	writerDone:=make(chan error,1)
	if enabled{
		if !g.persistent.health().Ready{t.Fatal("cache unavailable")}
		go func(){
			for _,symbol:=range names{
				k:=persistence.Series{Namespace:"synthetic-load",Symbol:symbol,Period:"1m",Adjust:"none",Session:"all"}
				token,err:=g.persistent.store.BeginObservation(ctx,k)
				if err!=nil{writerDone<-err;return}
				bars:=toDisk(denseFixture(now.Unix()-3600,20))
				if err=g.persistent.store.Commit(ctx,k,token,bars,&persistence.Proof{Range:persistence.Range{From:bars[0].Time,To:bars[19].Time},Evidence:fmt.Sprintf("dense-v1:%d",now.Unix())});err!=nil{writerDone<-err;return}
			}
			writerDone<-nil
		}()
	}else{writerDone<-nil}
	listener:=up.getListeners().OnCandlestick
	var samples []time.Duration
	var final NormalizedCandlestick
	for round:=0;round<6;round++{
		final=denseFixture(now.Unix()+int64(round)*60,1)[0]
		for _,symbol:=range names{
			event:=NormalizedPushCandlestick{Symbol:symbol,Market:MarketUS,Period:Period1m,Candlestick:final}
			start:=time.Now()
			listener(event)
			elapsed:=time.Since(start)
			if round>0{samples=append(samples,elapsed)}
		}
	}
	if err:=<-writerDone;err!=nil{t.Fatalf("concurrent persistence: %v",err)}
	for _,symbol:=range names{
		rows,ok:=h.GetLiveCandlesticks(symbol,Period1m,1,AdjustNone,SessionAll)
		if !ok || len(rows)!=1 || !reflect.DeepEqual(rows[0],final){t.Fatalf("live ring %s not current: %v",symbol,rows)}
	}
	return perfPercentile(samples,99),len(samples)
}

func TestPersistent480PushLatencyGate(t *testing.T){
	if os.Getenv("LB_HUB_RUN_PERF")!="1"{t.Skip("isolated performance job only")}
	off,n:=runPersistentPushLoad(t,false)
	on,_:=runPersistentPushLoad(t,true)
	delta:=max(time.Duration(0),on-off)
	t.Logf("GATE live_push symbols=480 samples=%d baseline_p99=%s enabled_p99=%s added_p99=%s limit=1ms",n,off,on,delta)
	if delta>time.Millisecond{t.Errorf("added push p99 %s > 1ms",delta)}
}
