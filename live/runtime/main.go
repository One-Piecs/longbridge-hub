package runtime

import (
	"context"
	"errors"
	"fmt"
	"strings"
	protocol "github.com/longbridge/openapi-protocol/go"
	"github.com/One-Piecs/longbridge-hub/v3/calendar"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/owner"
	"github.com/longbridge/openapi-go"
	"github.com/longbridge/openapi-go/config"
	"github.com/longbridge/openapi-go/quote"
	"github.com/shopspring/decimal"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"sync"
	"syscall"
	"time"
)

type provider struct{ q *quote.QuoteContext; probeWS bool }

func price(d *decimal.Decimal) string {
	if d == nil {
		return ""
	}
	return d.String()
}
func session(v quote.TradeSessionType) string {
	switch quote.TradeSession(v) {
	case quote.TradeSessionNormal:
		return "regular"
	case quote.TradeSessionPreTrade:
		return "pre"
	case quote.TradeSessionPostTrade:
		return "post"
	case quote.TradeSessionOvernight:
		return "overnight"
	default:
		return "unknown"
	}
}
func (p *provider) Subscribe(c context.Context, s string) error {
	return p.q.Subscribe(c, []string{s}, []quote.SubType{quote.SubTypeQuote}, true)
}
func (p *provider) Unsubscribe(c context.Context, s string) error {
	return p.q.Unsubscribe(c, false, []string{s}, []quote.SubType{quote.SubTypeQuote})
}
func (p *provider) Close() error { return p.q.Close() }

// quoteFrom converts a pulled quote. SecurityQuote carries no trade session,
// so Session stays "unknown" instead of being guessed.
func quoteFrom(q *quote.SecurityQuote, receivedAt int64) hub.Quote {
	return hub.Quote{Symbol: q.Symbol, Last: price(q.LastDone), PrevClose: price(q.PrevClose), EventAt: q.Timestamp * 1000, ReceivedAt: receivedAt, Source: "longbridge", Quality: "unknown", Session: "unknown"}
}
func (p *provider) Quotes(c context.Context, ss []string) ([]hub.Quote, error) {
	qs, e := p.q.Quote(c, ss)
	if e != nil {
		return nil, e
	}
	out := []hub.Quote{}
	for _, q := range qs {
		if q != nil {
			out = append(out, quoteFrom(q, time.Now().UnixMilli()))
		}
	}
	return out, nil
}
// Restrict active diagnostics to the already connected WS transport;
// SDK HTTP retry behavior is not covered by the one-attempt local budget.
func(p *provider) SupportsQuoteProbe()bool{return p.probeWS}
func(p *provider) ProbeQuote(ctx context.Context,s string)([]hub.Quote,error){
	if !p.probeWS{return nil,hub.ErrUnsupported}
	rows,e:=p.Quotes(ctx,[]string{s})
	return rows,classifyPermissionProbeError(e)
}
func classifyPermissionProbeError(e error)error{
	var upstream *protocol.LBError
	if errors.As(e,&upstream){
		switch upstream.Code{
		case 301603:return hub.ErrQuoteSymbolNotFound
		case 301604:return hub.ErrQuotePermissionDenied
		}
	}
	return e
}
func (p *provider) History(c context.Context, q hub.Query) (hub.Series, error) {
	periods := map[string]quote.Period{"1m": quote.PeriodOneMinute, "5m": quote.PeriodFiveMinute, "15m": quote.PeriodFifteenMinute, "30m": quote.PeriodThirtyMinute, "1h": quote.PeriodSixtyMinute, "1d": quote.PeriodDay, "1w": quote.PeriodWeek, "1M": quote.PeriodMonth}
	a := quote.AdjustTypeNo
	if q.Adjustment == "forward" {
		a = quote.AdjustTypeForward
	}
	if q.Session != "regular" {
		return hub.Series{}, hub.ErrUnsupported
	}
	bs, e := p.q.Candlesticks(c, q.Symbol, periods[q.Period], int32(q.Count), a)
	if e != nil {
		return hub.Series{}, e
	}
	r := hub.Series{Symbol: q.Symbol, Period: q.Period, Adjustment: q.Adjustment, Session: q.Session, Source: "longbridge", Quality: "unknown", Bars: []hub.Bar{}}
	for _, b := range bs {
		if b != nil {
			r.Bars = append(r.Bars, hub.Bar{OpenAt: b.Timestamp * 1000, Open: price(b.Open), High: price(b.High), Low: price(b.Low), Close: price(b.Close), Volume: b.Volume})
		}
	}
	return r, nil
}
func Main() {
	if len(os.Args)>=2&&os.Args[1]=="serve-child"{
		if len(os.Args)!=4||os.Args[2]!="--env-file"{log.Fatal("usage: serve-child --env-file ABS_PATH")}
		ctx,stop:=signal.NotifyContext(context.Background(),os.Interrupt,syscall.SIGTERM);defer stop()
		if err:=runChild(ctx,os.Args[3],os.Stdin);err!=nil{log.Fatal(err)}
		return
	}
	if len(os.Args)>=2&&os.Args[1]=="auth"{
		path:=""
		if len(os.Args)==4&&os.Args[2]=="--env-file"{path=os.Args[3];if !filepath.IsAbs(path){log.Fatal("auth requires an absolute env-file path")}}else if len(os.Args)!=2{log.Fatal("usage: longbridge-hub-v3 auth [--env-file ABS_PATH]")}
		ctx,stop:=signal.NotifyContext(context.Background(),os.Interrupt,syscall.SIGTERM);defer stop()
		if err:=runAuth(ctx,os.Stdout,path);err!=nil{log.Fatal(err)};return
	}
	if len(os.Args)==4&&os.Args[2]=="--env-file"&&os.Args[1]=="permissions"{
		os.Exit(managedPermissions(os.Args[3],os.Stdout))
	}
	if len(os.Args)==4&&os.Args[2]=="--env-file"&&(os.Args[1]=="status"||os.Args[1]=="quiescent"){
		if os.Args[1]=="quiescent"{if err:=managedQuiescent(os.Args[3]);err!=nil{log.Fatal(err)};return}
		code:=managedStatus(os.Args[3],os.Stdout)
		os.Exit(code)
	}
	if len(os.Args)==4&&os.Args[2]=="--env-file"&&(os.Args[1]=="serve"||os.Args[1]=="doctor"){
		if err:=runManaged(os.Args[3],os.Args[1]=="doctor",os.Stdout);err!=nil{log.Fatal(err)};return
	}
	if len(os.Args)==2&&os.Args[1]=="version"{if err:=writeVersion(os.Stdout);err!=nil{log.Fatal(err)};return}
	if len(os.Args)==2&&os.Args[1]=="serve"{if err:=run();err!=nil{log.Fatal(err)};return}
	if len(os.Args)>=2&&os.Args[1]=="trade-probe"{
		ctx,stop:=signal.NotifyContext(context.Background(),os.Interrupt,syscall.SIGTERM)
		defer stop()
		if err:=runTradeProbe(ctx,os.Args[2:],os.Stdout);err!=nil{log.Fatal(err)}
		return
	}
	if len(os.Args) == 2 && os.Args[1] == "candle-sdk-audit" {
		if err := writeCandleSDKAudit(os.Stdout); err != nil { log.Fatal(err) }
		return
	}
	if len(os.Args) == 3 && (os.Args[1] == "serve-config" || os.Args[1] == "doctor-config") {
		if err := runManaged(os.Args[2], os.Args[1] == "doctor-config", os.Stdout); err != nil {
			log.Fatal(err)
		}
		return
	}
	if len(os.Args) == 2 && os.Args[1] == "schema-version" {
		fmt.Println(doctorSchemaVersion)
		return
	}
	if len(os.Args) == 2 && os.Args[1] == "doctor" {
		if err := doctor(os.Getenv, os.Stdout); err != nil {
			log.Fatal(err)
		}
		return
	}
	if len(os.Args) != 1 {
		log.Fatal("usage: longbridge-hub-v3 [serve|auth|version|doctor|schema-version|candle-sdk-audit|trade-probe FLAGS|serve-config ABS_PATH|doctor-config ABS_PATH]")
	}
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx,stop:=signal.NotifyContext(context.Background(),os.Interrupt,syscall.SIGTERM)
	defer stop()
	return runContext(ctx)
}
func runContext(parent context.Context) error {
	return runRuntime(parent,os.Getenv,cliQuoteFactory,nil)
}

// runRuntime is the shared assembly path. Only the CLI factory may modify
// process-wide SDK configuration; embedded callers inject their own factory.
func runRuntime(parent context.Context,getenv func(string)string,factory QuoteFactory,ready func(string)) (result error) {
	ctx,stop:=context.WithCancel(parent);defer stop()
	if e:=ctx.Err();e!=nil{return e}
	token, id := getenv("LB_HUB_TOKEN"), getenv("LB_CLIENT_ID")
	if len(token)<16 {return fmt.Errorf("set LB_HUB_TOKEN of at least 16 characters")}
	if id!=""&&!validOAuthClientID(id){return fmt.Errorf("invalid LB_CLIENT_ID")}

	proxy,e:=readUpstreamProxy(getenv)
	if e!=nil{return e}
	lan,e:=readLAN(getenv)
	if e!=nil{return e}
	qp, e := readQuotePolicy(getenv)
	if e != nil {
		return e
	}
	pc, e := readPersistenceConfig(getenv, token)
	if e != nil {
		return e
	}
	mc, e := readMinuteRefresh(getenv, pc)
	if e != nil { return e }
	dir,e:=liveDataDir(getenv("LB_HUB_DATA"))
	if e!=nil{return e}
	lock, e := owner.Acquire(dir)
	if e != nil {
		return fmt.Errorf("cannot acquire owner lock: %w", e)
	}
	defer func(){result=errors.Join(result,lock.Release())}()
	// Reserve the fixed loopback port before OAuth or any provider session.
	// A second local live instance with a different data directory must
	// fail here, rather than briefly creating another upstream owner.
	listener, e := net.Listen("tcp4", "127.0.0.1:44131")
	if e != nil {
		return fmt.Errorf("cannot reserve V3 loopback port: %w", e)
	}
	defer listener.Close()
	var remote net.Listener
	if lan!=nil{
		remote,e=lan.listen();if e!=nil{return e}
		defer remote.Close()
	}
	if e=ctx.Err();e!=nil{return e}
	var proxyURL string
	if proxy!=nil{proxyURL=proxy.String()}
	q,transport,cleanup,e:=factory(ctx,QuoteOptions{ClientID:id,ProxyURL:proxyURL})
	if cleanup!=nil{defer cleanup()}
	if errors.Is(e,ErrAuthRequired){
		if q!=nil{_ = q.Close();return fmt.Errorf("invalid auth-required factory result")}
		if ctx.Err()!=nil{return ctx.Err()}
		if ready!=nil{ready("auth_required")}
		return serveNetwork(ctx,listener,remote,lan,withPermissionHealth(authRequiredHandler(token),token,"auth_required",unknownPermissions("auth_required")),token)
	}
	if e!=nil{if q!=nil{_ = q.Close()};return e}
	if q==nil{return fmt.Errorf("quote factory returned no context")}
	if e=ctx.Err();e!=nil{_ = q.Close();return e}
	permissions:=newPermissionService(transport,q,time.Now())
	p := &provider{q:q,probeWS:transport==""||strings.EqualFold(strings.TrimSpace(transport),"ws")}
	h := hub.New(p, 480, 64)
	defer func(){stop();result=errors.Join(result,h.Close())}()
	handler, e := hub.HandlerWithQuotePolicy(h, token, qp)
	if e != nil {
		return e
	}
	factorsMounted := false
	var refresh *historysync.MinuteRunner
	if pc.enabled {
		source, e := p.historyPageSource(pc.api.Scope, pc.api.Basis)
		if e != nil {
			return e
		}
		store, history, e := openPersistentHistory(dir, pc, source)
		if e != nil {
			return fmt.Errorf("initialize market database: %w", e)
		}
		defer func(){result=errors.Join(result,store.Close())}()
		defer history.Close()
		handler = withCandleQuality(combineHandlers(handler, history),token,store)
		factorsMounted = history.factors != nil
		if len(mc.Targets)>0 {
			refresh,e=historysync.NewMinuteRunnerWithRepair(mc,history.coalescer,store)
			if e!=nil{return e}
			refreshCtx,cancelRefresh:=context.WithCancel(ctx)
			refreshDone:=make(chan struct{})
			go func(){defer close(refreshDone);_ = refresh.Run(refreshCtx)}()
			defer func(){cancelRefresh();<-refreshDone}()
		}
		log.Printf("persistent history enabled: %s", filepath.Join(dir, "market.db"))
	}
	supervised := make(chan struct{})
	go func() {
		defer close(supervised)
		h.Supervise(ctx, time.Second, 30*time.Second)
	}()
	defer func() {
		stop()
		<-supervised
	}()
	q.OnQuote(func(v *quote.PushQuote) {
		if v == nil {
			return
		}
		h.Publish(hub.Quote{Symbol: v.Symbol, Last: price(v.LastDone), EventAt: v.Timestamp * 1000, Source: "longbridge", Quality: "unknown", Session: session(v.TradeSession), SourceSequence: v.Sequence})
	})
	if e=ctx.Err();e!=nil{return e}
	if ready!=nil{ready("ok")}
	return serveNetwork(ctx,listener,remote,lan,withPermissionService(withMinuteRefreshStatus(withCapabilities(handler, token, pc.enabled, factorsMounted),token,refresh),token,"running",permissions),token)
}

// cliQuoteFactory is the only service path allowed to change process
// proxy globals. It is not an embedded factory.
func cliQuoteFactory(ctx context.Context,o QuoteOptions)(*quote.QuoteContext,string,func(),error){
	proxy,e:=readUpstreamProxy(func(k string)string{if k=="LB_HUB_UPSTREAM_PROXY"{return o.ProxyURL};return ""})
	if e!=nil{return nil,"",nil,e}
	if e=applyUpstreamProxy(proxy);e!=nil{return nil,"",nil,e}
	auth,e:=loadCachedOAuth(o.ClientID,time.Now())
	if e!=nil{return nil,"",nil,ErrAuthRequired}
	cfg,e:=config.New(config.WithOAuthClient(auth))
	if e!=nil{return nil,"",nil,fmt.Errorf("config failed")}
	if e=configureSDKProxy(cfg,proxy);e!=nil{return nil,"",nil,e}
	var cleanup func()
	if cfg.Client!=nil{cleanup=cfg.Client.CloseIdleConnections}
	if e=ctx.Err();e!=nil{return nil,"",cleanup,e}
	q,e:=quote.NewFromCfg(cfg)
	if e!=nil{return nil,"",cleanup,fmt.Errorf("quote context failed")}
	return q,cfg.QuoteTransport,cleanup,nil
}

// Drain admissions before closing persistence. Shutdown does not wait
// for hijacked WebSockets; track handler lifetime explicitly as well.
type drainingHandler struct{
	mu sync.Mutex
	closed bool
	active sync.WaitGroup
	next http.Handler
}
func(d *drainingHandler) ServeHTTP(w http.ResponseWriter,r *http.Request){
	d.mu.Lock()
	if d.closed{d.mu.Unlock();http.Error(w,"service closing",http.StatusServiceUnavailable);return}
	d.active.Add(1)
	d.mu.Unlock()
	defer d.active.Done()
	d.next.ServeHTTP(w,r)
}
func(d *drainingHandler) stop(){
	d.mu.Lock();d.closed=true;d.mu.Unlock()
}
func serveLocal(ctx context.Context,listener net.Listener,handler http.Handler)error{
	ctx,stop:=context.WithCancel(ctx);defer stop()
	drain:=&drainingHandler{next:handler}
	srv := &http.Server{
		Addr: listener.Addr().String(), Handler: drain,
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
		IdleTimeout: 60 * time.Second,
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		<-ctx.Done()
		drain.stop()
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if srv.Shutdown(c) != nil {_ = srv.Close()}
	}()
	e := srv.Serve(listener)
	stop()
	<-done
	// If a buggy handler ignores cancellation, keep the owner and storage
	// until it exits. Close(ctx) may time out but never claims release.
	drain.active.Wait()
	if e == http.ErrServerClosed {return nil}
	return e
}

// calendarSnapshot builds a calendar snapshot from the provider's trading
// days and sessions. Times are the provider's local HHMM values.
func calendarSnapshot(ctx context.Context, q *quote.QuoteContext, m openapi.Market, zone string, from, to time.Time) (calendar.Snapshot, error) {
	snap := calendar.Snapshot{Version: "longbridge-openapi-go-v0.33.0@" + time.Now().UTC().Format("2006-01-02"), Market: calendar.Market(m), Zone: zone, From: from.Format("2006-01-02"), To: to.Format("2006-01-02"), TradeDays: []string{}, HalfDays: []string{}}
	seen := map[string]bool{}
	half := map[string]bool{}
	// Query in windows; the API limits the range of one request.
	for b := from; !b.After(to); b = b.AddDate(0, 0, 28) {
		end := b.AddDate(0, 0, 27)
		if end.After(to) {
			end = to
		}
		days, e := q.TradingDays(ctx, m, &b, &end)
		if e != nil {
			return snap, e
		}
		for _, d := range days.TradeDay {
			s := d.Format("2006-01-02") // the SDK parsed the provider date; do not shift its zone
			if !seen[s] {
				seen[s] = true
				snap.TradeDays = append(snap.TradeDays, s)
			}
		}
		for _, d := range days.HalfTradeDay {
			half[d.Format("2006-01-02")] = true
		}
	}
	// Observed 2026-12-08: the provider lists half days only in HalfTradeDay,
	// not in TradeDay. A half day is still a trading day.
	for d := range half {
		snap.HalfDays = append(snap.HalfDays, d)
		if !seen[d] {
			snap.TradeDays = append(snap.TradeDays, d)
		}
	}
	sort.Strings(snap.TradeDays)
	sort.Strings(snap.HalfDays)
	ss, e := q.TradingSession(ctx)
	if e != nil {
		return snap, e
	}
	for _, s := range ss {
		if s == nil || s.Market != m {
			continue
		}
		for _, p := range s.TradeSession {
			if p == nil {
				continue
			}
			snap.Periods = append(snap.Periods, calendar.PeriodSpec{Begin: clock(p.BegTime), End: clock(p.EndTime), Session: session(quote.TradeSessionType(p.TradeSession))})
		}
	}
	return snap, nil
}

func clock(hhmm int32) string { return fmt.Sprintf("%02d:%02d", hhmm/100, hhmm%100) }
