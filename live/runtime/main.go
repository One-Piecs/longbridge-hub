package runtime

import (
	"context"
	"fmt"
	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/internal/cli"
	"github.com/One-Piecs/longbridge-hub/v3/internal/engine"
	lbprovider "github.com/One-Piecs/longbridge-hub/v3/internal/provider/longbridge"
	"github.com/One-Piecs/longbridge-hub/v3/internal/transport/httpapi"
	"github.com/One-Piecs/longbridge-hub/v3/owner"
	"github.com/longbridge/openapi-go/config"
	"github.com/longbridge/openapi-go/quote"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

func Main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code, err := cli.Dispatch(ctx, os.Args[1:], os.Stdin, os.Stdout, cli.Commands{
		Serve: runContext, Managed: runManagedContext, Auth: runAuth, Child: runChild,
		Permissions: managedPermissions, Status: managedStatus, Quiescent: managedQuiescent,
		Version: writeVersion, Doctor: func(w io.Writer) error { return doctor(os.Getenv, w) },
		Audit: writeCandleSDKAudit, TradeProbe: runTradeProbe, SchemaVersion: doctorSchemaVersion,
	})
	stop()
	if err != nil {
		log.Print(err)
	}
	if code != 0 {
		os.Exit(code)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return runContext(ctx)
}
func runContext(parent context.Context) error {
	return runRuntime(parent, os.Getenv, cliQuoteFactory, nil)
}

// runRuntime is the shared assembly path. Only the CLI factory may modify
// process-wide SDK configuration; embedded callers inject their own factory.
func runRuntime(parent context.Context, getenv func(string) string, factory QuoteFactory, ready func(string)) (result error) {
	ctx, stop := context.WithCancel(parent)
	defer stop()
	if e := ctx.Err(); e != nil {
		return e
	}
	token, id := getenv("LB_HUB_TOKEN"), getenv("LB_CLIENT_ID")
	if len(token) < 16 {
		return fmt.Errorf("set LB_HUB_TOKEN of at least 16 characters")
	}
	if id != "" && !validOAuthClientID(id) {
		return fmt.Errorf("invalid LB_CLIENT_ID")
	}

	proxy, e := readUpstreamProxy(getenv)
	if e != nil {
		return e
	}
	lan, e := readLAN(getenv)
	if e != nil {
		return e
	}
	qp, e := readQuotePolicy(getenv)
	if e != nil {
		return e
	}
	pc, e := readPersistenceConfig(getenv, token)
	if e != nil {
		return e
	}
	mc, e := readMinuteRefresh(getenv, pc)
	if e != nil {
		return e
	}
	dir, e := liveDataDir(getenv("LB_HUB_DATA"))
	if e != nil {
		return e
	}
	dir, e = filepath.Abs(dir)
	if e != nil {
		return e
	}
	providerDir, e := owner.DefaultProviderLockDir()
	if e != nil {
		return e
	}
	var listener, remote net.Listener
	// The legacy HTTP adapter still reserves its fixed local port before
	// provider startup; Engine itself has no network dependency.
	prepare := func() (func(), error) {
		release := func() {
			if remote != nil {
				_ = remote.Close()
			}
			if listener != nil {
				_ = listener.Close()
			}
		}
		var err error
		listener, err = net.Listen("tcp4", "127.0.0.1:44131")
		if err != nil {
			return release, fmt.Errorf("cannot reserve V3 loopback port: %w", err)
		}
		if lan != nil {
			remote, err = lan.listen()
			if err != nil {
				return release, err
			}
		}
		return release, nil
	}
	var proxyURL string
	if proxy != nil {
		proxyURL = proxy.String()
	}
	connect := func(ctx context.Context) (engine.Connection, error) {
		q, transport, cleanup, e := factory(ctx, QuoteOptions{ClientID: id, ProxyURL: proxyURL})
		c := engine.Connection{Cleanup: cleanup}
		if q != nil {
			p := lbprovider.NewProvider(q, transport == "" || strings.EqualFold(strings.TrimSpace(transport), "ws"))
			c.Provider = p
			if e == nil && ctx.Err() == nil {
				c.Permissions = newPermissionService(transport, q, time.Now())
				c.HistorySource = func(scope, basis string) (historysync.Source, error) { return p.HistoryPageSource(scope, basis) }
				c.BindQuotes = p.OnQuote
			}
		}
		return c, e
	}
	options := engine.Options{DataDir: dir, ProviderLockDir: providerDir, QuotePolicy: qp, HistoryEnabled: pc.enabled,
		HistoryOptions: engine.HistoryOptions{Guard: pc.guard, FactorSource: pc.factorSource, AllowFactorWrite: pc.factorAdminToken != ""},
		Source:         pc.api.Source, Scope: pc.api.Scope, Basis: pc.api.Basis, Minute: mc}
	return engine.Run(ctx, options, prepare, connect, func(ctx context.Context, s engine.Session) error {
		if s.State == "auth_required" {
			if ready != nil {
				ready(s.State)
			}
			return serveNetwork(ctx, listener, remote, lan, withPermissionService(authRequiredHandler(token), token, s.State, s.Entitlement), token)
		}
		handler := hub.HandlerWithQuoteService(s.Quotes, token)
		factorsMounted := false
		if s.History != nil {
			history, e := httpapi.HistoryHandler(s.History, pc.api, pc.factorSource, pc.factorAdminToken)
			if e != nil {
				return e
			}
			handler = withCandleQuality(combineHandlers(handler, history), token, s.History.Store())
			factorsMounted = s.History.Factors() != nil
			log.Printf("persistent history enabled: %s", filepath.Join(dir, "market.db"))
		}
		if e := ctx.Err(); e != nil {
			return e
		}
		if ready != nil {
			ready("ok")
		}
		return serveNetwork(ctx, listener, remote, lan, withPermissionService(withMinuteRefreshStatus(withCapabilities(handler, token, pc.enabled, factorsMounted), token, s.Minute), token, "running", s.Entitlement), token)
	})

}

// cliQuoteFactory is the only service path allowed to change process
// proxy globals. It is not an embedded factory.
func cliQuoteFactory(ctx context.Context, o QuoteOptions) (*quote.QuoteContext, string, func(), error) {
	proxy, e := readUpstreamProxy(func(k string) string {
		if k == "LB_HUB_UPSTREAM_PROXY" {
			return o.ProxyURL
		}
		return ""
	})
	if e != nil {
		return nil, "", nil, e
	}
	if e = applyUpstreamProxy(proxy); e != nil {
		return nil, "", nil, e
	}
	auth, e := loadCachedOAuth(o.ClientID, time.Now())
	if e != nil {
		return nil, "", nil, ErrAuthRequired
	}
	cfg, e := config.New(config.WithOAuthClient(auth))
	if e != nil {
		return nil, "", nil, fmt.Errorf("config failed")
	}
	if e = configureSDKProxy(cfg, proxy); e != nil {
		return nil, "", nil, e
	}
	var cleanup func()
	if cfg.Client != nil {
		cleanup = cfg.Client.CloseIdleConnections
	}
	if e = ctx.Err(); e != nil {
		return nil, "", cleanup, e
	}
	q, e := quote.NewFromCfg(cfg)
	if e != nil {
		return nil, "", cleanup, fmt.Errorf("quote context failed")
	}
	return q, cfg.QuoteTransport, cleanup, nil
}

func serveLocal(ctx context.Context, listener net.Listener, handler http.Handler) error {
	return httpapi.Serve(ctx, listener, handler)
}
