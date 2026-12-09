package runtime

import (
	"context"
	"errors"
	hubconfig "github.com/One-Piecs/longbridge-hub/v3/internal/config"
	"github.com/One-Piecs/longbridge-hub/v3/internal/engine"
	"github.com/One-Piecs/longbridge-hub/v3/internal/transport/httpapi"
	"net/http"

	"github.com/One-Piecs/longbridge-hub/v3/historyapi"
	"github.com/One-Piecs/longbridge-hub/v3/historysync"
)

const historyBasis = hubconfig.HistoryBasis

type persistenceConfig struct {
	enabled          bool
	factorSource     string
	factorAdminToken string
	api              historyapi.Config
	guard            historysync.GuardConfig
}

func readPersistenceConfig(env func(string) string, token string) (persistenceConfig, error) {
	p, e := hubconfig.ReadHistoryPolicy(env, token)
	if e != nil {
		return persistenceConfig{}, e
	}
	c := persistenceConfig{enabled: p.Enabled, factorSource: p.FactorSource, factorAdminToken: p.FactorAdminToken, guard: p.Guard}
	if p.Enabled {
		c.api = historyapi.Config{Token: token, Source: p.Source, Scope: p.Scope, Basis: p.Basis}
	}
	return c, nil
}

type persistentHistory struct {
	http.Handler
	*engine.History
}

// The runtime retains the data owner. Engine owns persistent resources;
// HTTP adaptation is separate and borrows the same resources.
func openPersistentHistory(ctx context.Context, dir string, c persistenceConfig, src historysync.Source) (*persistentHistory, error) {
	h, e := engine.OpenHistory(ctx, dir, engine.HistoryOptions{Guard: c.guard, FactorSource: c.factorSource, AllowFactorWrite: c.factorAdminToken != ""}, src)
	if e != nil {
		return nil, e
	}
	handler, e := httpapi.HistoryHandler(h, c.api, c.factorSource, c.factorAdminToken)
	if e != nil {
		return nil, errors.Join(e, h.Close())
	}
	return &persistentHistory{Handler: handler, History: h}, nil
}

func combineHandlers(realtime, history http.Handler) http.Handler {
	return httpapi.CombineHandlers(realtime, history)
}
