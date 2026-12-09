package runtime

import (
	"context"
	"io"
	"github.com/One-Piecs/longbridge-hub/v3/internal/cli"
	"errors"
	"fmt"
	"strings"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/owner"
	"github.com/longbridge/openapi-go/config"
	"github.com/longbridge/openapi-go/quote"
	lbprovider "github.com/One-Piecs/longbridge-hub/v3/internal/provider/longbridge"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"github.com/One-Piecs/longbridge-hub/v3/internal/transport/httpapi"
	"syscall"
	"time"
)

func Main() {
 ctx,stop:=signal.NotifyContext(context.Background(),os.Interrupt,syscall.SIGTERM)
 code,err:=cli.Dispatch(ctx,os.Args[1:],os.Stdin,os.Stdout,cli.Commands{
  Serve:runContext,Managed:runManagedContext,Auth:runAuth,Child:runChild,
  Permissions:managedPermissions,Status:managedStatus,Quiescent:managedQuiescent,
  Version:writeVersion,Doctor:func(w io.Writer)error{return doctor(os.Getenv,w)},
  Audit:writeCandleSDKAudit,TradeProbe:runTradeProbe,SchemaVersion:doctorSchemaVersion,
 })
 stop()
 if err!=nil{log.Print(err)}
 if code!=0{os.Exit(code)}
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
	p := lbprovider.NewProvider(q,transport==""||strings.EqualFold(strings.TrimSpace(transport),"ws"))
	h := hub.New(p, 480, 64)
	defer func(){stop();result=errors.Join(result,h.Close())}()
	handler, e := hub.HandlerWithQuotePolicy(h, token, qp)
	if e != nil {
		return e
	}
	factorsMounted := false
	var refresh *historysync.MinuteRunner
	if pc.enabled {
		source, e := p.HistoryPageSource(pc.api.Scope, pc.api.Basis)
		if e != nil {
			return e
		}
		history, e := openPersistentHistory(ctx, dir, pc, source)
		if e != nil {
			return fmt.Errorf("initialize market database: %w", e)
		}
		defer func(){result=errors.Join(result,history.Close())}()
		store:=history.Store()
		handler = withCandleQuality(combineHandlers(handler, history),token,store)
		factorsMounted = history.Factors() != nil
		if len(mc.Targets)>0 {
			refresh,e=historysync.NewMinuteRunnerWithRepair(mc,history.Coalescer(),store)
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
	p.OnQuote(func(v hub.Quote){h.Publish(v)})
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

func serveLocal(ctx context.Context,listener net.Listener,handler http.Handler)error{
 return httpapi.Serve(ctx,listener,handler)
}

