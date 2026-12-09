package httpapi

import (
	"github.com/One-Piecs/longbridge-hub/v3/historyapi"
	"github.com/One-Piecs/longbridge-hub/v3/internal/engine"
	"net/http"
)

// HistoryHandler borrows resources; it never owns their lifecycle.
func HistoryHandler(h *engine.History, c historyapi.Config, factorSource, adminToken string) (http.Handler, error) {
	service, e := engine.NewHistoryService(h, c.Source, c.Scope, c.Basis)
	if e != nil {
		return nil, e
	}
	var factors historyapi.FactorReader
	var factorService *engine.FactorService
	if h.Factors() != nil {
		factorService, e = engine.NewFactorService(service)
		if e != nil {
			return nil, e
		}
		factors = factorService
	}
	handler, e := historyapi.NewWithFactors(service, service, c, h.Budget, factors, factorSource)
	if e != nil {
		return nil, e
	}
	if adminToken != "" {
		if factorService == nil {
			return historyapi.WithFactorImport(handler, c, factorSource, adminToken, nil)
		}
		return historyapi.WithFactorImport(handler, c, factorSource, adminToken, factorService)
	}
	return handler, nil
}

func CombineHandlers(realtime, history http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/v3/compat/v2/history", history)
	mux.Handle("/v3/history", history)
	mux.Handle("/v3/capabilities", history)
	mux.Handle("/v3/factors", history)
	mux.Handle("/v3/admin/factors/import", history)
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
