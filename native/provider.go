package native

import (
	"context"
	"errors"
	"path/filepath"

	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/internal/engine"
	lbprovider "github.com/One-Piecs/longbridge-hub/v3/internal/provider/longbridge"
)

// providerFactory captures one user home from the same provider lock path.
// A later host environment change cannot redirect the OAuth cache to another
// directory while the Engine holds the original owner lock.
func providerFactory(c Config, lockDir string) (engine.Factory, error) {
	if c.ClientID == "" {
		return func(context.Context) (engine.Connection, error) { return engine.Connection{}, engine.ErrAuthRequired }, nil
	}
	proxy, err := lbprovider.ReadProxy(func(k string) string {
		if k == "LB_HUB_UPSTREAM_PROXY" {
			return c.ProxyURL
		}
		return ""
	})
	if err != nil {
		return nil, ErrInvalid
	}
	if !lbprovider.IsolatedSDKAvailable() {
		return nil, ErrAuthorizedUnavailable
	}
	o := lbprovider.IsolatedOptions{ClientID: c.ClientID, Home: filepath.Dir(lockDir), ExpectedMemberID: c.ExpectedMemberID}
	if proxy != nil {
		o.ProxyURL = proxy.String()
	}
	return func(ctx context.Context) (engine.Connection, error) {
		p, permissions, cleanup, err := lbprovider.OpenIsolated(ctx, o)
		if errors.Is(err, lbprovider.ErrAuthRequired) {
			return engine.Connection{}, engine.ErrAuthRequired
		}
		if err != nil {
			return engine.Connection{}, err
		}
		return engine.Connection{Provider: p, Permissions: permissions, Cleanup: cleanup,
			BindQuotes: p.OnQuote, HistorySource: func(scope, basis string) (historysync.Source, error) { return p.HistoryPageSource(scope, basis) }}, nil
	}, nil
}
