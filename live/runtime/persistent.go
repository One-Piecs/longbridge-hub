package runtime

import (
	"context"
	"fmt"
	"net/http"
	"path/filepath"
	"sync"

	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"strconv"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/historyapi"
	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/persist"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

const historyBasis = "date-v1"

type persistenceConfig struct {
	enabled bool
	factorSource string
	factorAdminToken string
	api     historyapi.Config
	guard   historysync.GuardConfig
}

// Parse before OAuth or filesystem changes. Limits are owner-defined local
// budgets, not claimed provider entitlements. No implicit live persistence.
func readPersistenceConfig(getenv func(string) string, token string) (persistenceConfig, error) {
	var c persistenceConfig
	admin, err := readFactorAdminConfig(getenv,token)
	if err!=nil{return c,err}
	if admin!=""&&getenv("LB_HUB_PERSIST")!="1"{return c,fmt.Errorf("factor import requires persistent history")}
	switch getenv("LB_HUB_PERSIST") {
	case "", "0":
		return c, nil
	case "1":
	default:
		return c, fmt.Errorf("LB_HUB_PERSIST must be 0 or 1")
	}
	if getenv("LB_HUB_PERSIST_ALLOWED") != "1" {
		return c, fmt.Errorf("verify market data retention rights and set LB_HUB_PERSIST_ALLOWED=1")
	}
	scope := getenv("LB_HUB_DATA_SCOPE")
	if scope == "" || len(scope) > 128 || len(token) < 16 {
		return c, fmt.Errorf("require opaque LB_HUB_DATA_SCOPE and LB_HUB_TOKEN of at least 16 characters")
	}
	// Conservative local defaults, not provider entitlements. Explicit invalid
	// nonempty overrides remain errors; scope and retention opt-in stay mandatory.
	value:=func(k, fallback string)string{if v:=getenv(k);v!=""{return v};return fallback}
	requests, e1 := strconv.Atoi(value("LB_HUB_HISTORY_REQUESTS","6"))
	symbols, e2 := strconv.Atoi(value("LB_HUB_HISTORY_SYMBOLS","3"))
	window, e3 := time.ParseDuration(value("LB_HUB_HISTORY_WINDOW","30s"))
	if e1 != nil || e2 != nil || e3 != nil || requests < 1 || requests > 10000 || symbols < 1 || symbols > 100000 || window < time.Millisecond || window > 24*time.Hour || window%time.Millisecond != 0 {
		return c, fmt.Errorf("set positive LB_HUB_HISTORY_REQUESTS, LB_HUB_HISTORY_SYMBOLS and LB_HUB_HISTORY_WINDOW (whole milliseconds, 1ms..24h) within local guard limits")
	}
	c.factorSource=getenv("LB_HUB_FACTOR_SOURCE")
	if admin!=""&&c.factorSource==""{return c,fmt.Errorf("factor import requires configured factor source")}
	c.factorAdminToken=admin
	if len(c.factorSource)>64{return c,fmt.Errorf("LB_HUB_FACTOR_SOURCE exceeds 64 bytes")}
	c.enabled = true
	c.api = historyapi.Config{Token: token, Source: "longbridge", Scope: scope, Basis: historyBasis}
	c.guard = historysync.GuardConfig{Scope: scope, MaxRequests: requests, Window: window, MaxSymbols: symbols}
	return c, nil
}

type persistentHistory struct {
	http.Handler
	coalescer *historysync.Coalescer
	factors *adjustment.Registry
	closeOnce sync.Once
}

func (h *persistentHistory) Close() { h.closeOnce.Do(func(){h.coalescer.Close();if h.factors!=nil{_ = h.factors.Close()}}) }

// Caller must hold the owner lock for dir for the lifetime of the returned
// store. Startup performs no source fetch. Close history before store and SDK.
func openPersistentHistory(dir string, c persistenceConfig, src historysync.Source) (*storage.Store, *persistentHistory, error) {
	s, err := persist.Open(filepath.Join(dir, "market.db"))
	if err != nil {
		return nil, nil, err
	}
	guard, err := historysync.NewPersistentGuardedSource(src, c.guard, s)
	if err != nil {
		s.Close()
		return nil, nil, err
	}
	engine, err := historysync.New(s, guard, historysync.Config{PageSize: 1000, MaxPages: 32, MaxPending: 16})
	if err != nil {
		s.Close()
		return nil, nil, err
	}
	flights, err := historysync.NewCoalescer(engine, 30*time.Second)
	if err != nil {
		s.Close()
		return nil, nil, err
	}
	var registry *adjustment.Registry
	var factors historyapi.FactorReader
	if c.factorSource!=""{
		ctx,cancel:=context.WithTimeout(context.Background(),10*time.Second)
		path:=filepath.Join(dir,"factors.db")
		registry,err=persist.OpenExistingFactorRegistryReadOnly(ctx,path)
		if err==nil&&c.factorAdminToken!=""{
			// Require an existing valid registry before reopening for writes.
			// The caller retains the same owner lock throughout.
			err=registry.Close()
			registry=nil
			if err==nil{registry,err=persist.OpenFactorRegistry(ctx,path,1024)}
		}
		cancel()
		if err!=nil{flights.Close();s.Close();return nil,nil,err}
		factors=registry
	}
	h, err := historyapi.NewWithFactors(s, flights, c.api, func(ctx context.Context) (storage.BudgetView, error) {
		return s.HistoryBudgetView(ctx, storage.HistoryBudget(c.guard), time.Now())
	},factors,c.factorSource)
	if err != nil {
		if registry!=nil{registry.Close()}
		flights.Close()
		s.Close()
		return nil, nil, err
	}
	if c.factorAdminToken!=""{
		h,err=historyapi.WithFactorImport(h,c.api,c.factorSource,c.factorAdminToken,registry)
		if err!=nil{registry.Close();flights.Close();s.Close();return nil,nil,err}
	}
	return s, &persistentHistory{Handler: h, coalescer: flights,factors:registry}, nil
}

func combineHandlers(realtime, history http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/v3/compat/v2/history", history)
	mux.Handle("/v3/history", history)
	mux.Handle("/v3/capabilities", history)
	mux.Handle("/v3/factors",history)
	mux.Handle("/v3/admin/factors/import",history)
	mux.Handle("/v3/sync", history)
	mux.Handle("/v3/sync-plan", history)
	mux.Handle("/v3/quota", history)
	mux.Handle("/v3/cache", history)
	mux.Handle("/v3/audit", history)
	mux.Handle("/v3/repairs", history)
	mux.Handle("/v3/snapshot", history)
	mux.Handle("/v3/revisions", history)
	mux.Handle("/v3/revision-stream", history)
	mux.Handle("/v3/revision-ws", history)
	// Do not allow the legacy unguarded history pull to bypass local budgets.
	mux.Handle("/v3/kline", history)
	mux.Handle("/", realtime)
	return mux
}
