package hub

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"
)

func auditBar(at int64, price float64, session TradeSessionName) NormalizedCandlestick {
	return NormalizedCandlestick{Time:at,Open:price,High:price,Low:price,Close:price,Volume:10,Session:session}
}

func TestClosedCandleDifferenceMissingTailAndCurrentExclusion(t *testing.T) {
	now:=time.Unix(1000,0)
	a,b,c:=auditBar(700,100,TradeSessionPre),auditBar(800,101,TradeSessionPre),auditBar(980,102,TradeSessionPre)
	f,l,n:=closedCandleDifference([]NormalizedCandlestick{a},[]NormalizedCandlestick{auditBar(600,99,TradeSessionPre),a,b,c},Period1m,now)
	if f!=800 || l!=800 || n!=2 { t.Fatalf("range=%d..%d compared=%d",f,l,n) }
	f,l,n=closedCandleDifference([]NormalizedCandlestick{a,b},[]NormalizedCandlestick{a,b,c},Period1m,now)
	if f!=0 || l!=0 || n!=2 { t.Fatalf("clean range=%d..%d compared=%d",f,l,n) }
}

type auditUpstream struct {
	stubSubUpstream
	muAudit sync.Mutex
	calls int
	rows []NormalizedCandlestick
}
func (u *auditUpstream) Candlesticks(_ context.Context,_ string,_ PeriodKey,_ int,_ AdjustMode,_ SessionMode)([]NormalizedCandlestick,error){
	u.muAudit.Lock()
	defer u.muAudit.Unlock()
	u.calls++
	return u.rows,nil
}

func TestCandleAuditSharedAndDoesNotRewriteLiveRing(t *testing.T) {
	at:=time.Unix(1000,0)
	up:=&auditUpstream{rows:[]NormalizedCandlestick{auditBar(700,100,TradeSessionPre),auditBar(800,101,TradeSessionPre)}}
	limiter:=newTestLimiter()
	defer limiter.Close()
	h:=NewSubscriptionHub(SubscriptionHubOptions{Upstream:up,Limiter:limiter,UnifiedUSSessions:true,Now:func()time.Time{return at}})
	defer h.Close()
	sock:=newFakeSocket()
	client:=h.RegisterClient(newReliableOutboundSocket(sock,"c","e"))
	key:="AAPL.US:1m"
	h.mu.Lock()
	client.candleKeys[key]=SessionAll
	h.candleSubs[key]=&candleSubEntry{symbol:"AAPL.US",period:Period1m,session:SessionAll,refCount:2}
	h.liveCandles[key]=&liveCandleEntry{session:SessionAll,bars:[]NormalizedCandlestick{up.rows[0]}}
	h.mu.Unlock()
	h.auditOneCandleSeries()
	h.auditOneCandleSeries()
	up.muAudit.Lock()
	if up.calls!=1 { t.Errorf("audit queries=%d want 1",up.calls) }
	up.muAudit.Unlock()
	if stats:=h.Stats();stats.CandleAuditMismatches!=1 || stats.CandleAuditDirtySeries!=1 { t.Fatalf("stats=%+v",stats) }
	if _,ok:=h.GetLiveCandlesticks("AAPL.US",Period1m,1,AdjustNone,SessionAll);ok {t.Fatal("dirty ring served as cache hit")}
	h.mu.Lock()
	if len(h.liveCandles[key].bars)!=1 { t.Error("audit mutated live ring") }
	h.mu.Unlock()
	sock.mu.Lock()
	defer sock.mu.Unlock()
	found:=false
	for _,msg:=range sock.sent { if msg["type"]=="candle_reconcile_needed" {found=true} }
	if !found {t.Fatal("missing reconciliation hint")}
}

func TestAuditPendingProjection(t *testing.T){
	s:=&candleSubEntry{symbol:"AAPL.US",period:Period1m}
	s.markAuditPending(barRevisionKey{time:100,session:TradeSessionPre})
	s.markAuditPending(barRevisionKey{time:200,session:TradeSessionIntraday})
	s.markAuditPending(barRevisionKey{time:300,session:TradeSessionPost})
	got:=s.auditTimes(SessionIntraday)
	if len(got)!=1 || got[0]!=200{t.Fatalf("RTH pending=%v",got)}
	got=s.auditTimes(SessionAll)
	if len(got)!=3 || got[0]!=100 || got[2]!=300{t.Fatalf("ETH pending=%v",got)}
}

func TestAuditOverflowNotifiesOnce(t *testing.T){
	s:=&candleSubEntry{}
	for i:=1;i<=maxCandleRing;i++{
		if !s.markAuditPending(barRevisionKey{time:int64(i),session:TradeSessionPre}){t.Fatal("premature limit")}
	}
	if !s.markAuditPending(barRevisionKey{time:int64(maxCandleRing+1),session:TradeSessionPre}) || !s.auditOverflow{t.Fatal("first overflow lost")}
	if s.markAuditPending(barRevisionKey{time:int64(maxCandleRing+2),session:TradeSessionPre}){t.Fatal("overflow notification repeated")}
	if s.auditNotice(SessionIntraday)["pendingOverflow"]!=true{t.Fatal("RTH missed unknown range")}
}

func TestAuditHintQueuedDuringSnapshot(t *testing.T){
	at:=time.Unix(1000,0)
	up:=&auditUpstream{rows:[]NormalizedCandlestick{auditBar(700,100,TradeSessionPre),auditBar(800,101,TradeSessionPre)}}
	limiter:=newTestLimiter()
	defer limiter.Close()
	h:=NewSubscriptionHub(SubscriptionHubOptions{Upstream:up,Limiter:limiter,UnifiedUSSessions:true,Now:func()time.Time{return at}})
	defer h.Close()
	sock:=newFakeSocket()
	client:=h.RegisterClient(newReliableOutboundSocket(sock,"c","e"))
	key:="AAPL.US:1m"
	h.mu.Lock()
	client.candleKeys[key]=SessionAll
	client.candlePending[key]=&clientCandlePending{}
	h.candleSubs[key]=&candleSubEntry{symbol:"AAPL.US",period:Period1m,session:SessionAll,refCount:1}
	h.liveCandles[key]=&liveCandleEntry{session:SessionAll,bars:[]NormalizedCandlestick{up.rows[0]}}
	h.mu.Unlock()
	h.auditOneCandleSeries()
	h.mu.Lock()
	n:=len(client.candlePending[key].notices)
	h.mu.Unlock()
	if n!=1{t.Fatalf("queued notices=%d",n)}
	h.sendJSON(client.WS,map[string]any{"type":"candlesticks_snapshot"})
	h.flushCandlePending(client,key)
	sock.mu.Lock()
	defer sock.mu.Unlock()
	if len(sock.sent)!=2||sock.sent[0]["type"]!="candlesticks_snapshot"||sock.sent[1]["type"]!="candle_reconcile_needed"{t.Fatalf("frames=%+v",sock.sent)}
}

func TestUnifiedUSConcurrentSubscribersShareOneWireSeed(t *testing.T){
	up:=&stubSubUpstream{}
	limiter:=newTestLimiter()
	defer limiter.Close()
	h:=NewSubscriptionHub(SubscriptionHubOptions{Upstream:up,Limiter:limiter,UnifiedUSSessions:true})
	defer h.Close()
	const clients=32
	var wg sync.WaitGroup
	for i:=0;i<clients;i++{
		c:=h.RegisterClient(newReliableOutboundSocket(newFakeSocket(),"c","e"))
		mode:="all"
		if i%2==0{mode="intraday"}
		wg.Add(1)
		go func(){
			defer wg.Done()
			req:=map[string]json.RawMessage{"symbol":json.RawMessage(`"AAPL.US"`),"period":json.RawMessage(`"1m"`),"session":json.RawMessage(`"`+mode+`"`)}
			if err:=h.handleSubscribeCandlesticks(t.Context(),c,req);err!=nil{t.Error(err)}
		}()
	}
	wg.Wait()
	up.mu.Lock()
	calls:=up.subCandleCalls
	up.mu.Unlock()
	h.mu.Lock()
	entry:=h.candleSubs["AAPL.US:1m"]
	refs:=0
	if entry!=nil{refs=entry.refCount}
	h.mu.Unlock()
	if calls!=1||refs!=clients{t.Fatalf("wire seeds=%d refs=%d want 1/%d",calls,refs,clients)}
}
