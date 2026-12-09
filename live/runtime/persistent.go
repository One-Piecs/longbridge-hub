package runtime

import (
	"context"
	"errors"
	"github.com/One-Piecs/longbridge-hub/v3/internal/engine"
	"github.com/One-Piecs/longbridge-hub/v3/internal/transport/httpapi"
	"fmt"
	"net/http"

	"strconv"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/historyapi"
	"github.com/One-Piecs/longbridge-hub/v3/historysync"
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

type persistentHistory struct{
 http.Handler
 *engine.History
}

// The runtime retains the data owner. Engine owns persistent resources;
// HTTP adaptation is separate and borrows the same resources.
func openPersistentHistory(ctx context.Context,dir string,c persistenceConfig,src historysync.Source)(*persistentHistory,error){
 h,e:=engine.OpenHistory(ctx,dir,engine.HistoryOptions{Guard:c.guard,FactorSource:c.factorSource,AllowFactorWrite:c.factorAdminToken!=""},src)
 if e!=nil{return nil,e}
 handler,e:=httpapi.HistoryHandler(h,c.api,c.factorSource,c.factorAdminToken)
 if e!=nil{return nil,errors.Join(e,h.Close())}
 return &persistentHistory{Handler:handler,History:h},nil
}

func combineHandlers(realtime,history http.Handler)http.Handler{return httpapi.CombineHandlers(realtime,history)}
