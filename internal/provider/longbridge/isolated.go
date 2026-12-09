package longbridge

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"time"

	hubconfig "github.com/One-Piecs/longbridge-hub/v3/internal/config"
	"github.com/One-Piecs/longbridge-hub/v3/internal/entitlement"
)

// ErrIsolatedSDKUnavailable indicates a stock developer build. There is
// deliberately no fallback to config.New or a subprocess.
var ErrIsolatedSDKUnavailable = errors.New("verified isolated SDK required")

var ErrMemberMismatch = errors.New("provider member identity missing or mismatched")

// IsolatedSDKAvailable reports the build capability only; it does not check account authorization.
func IsolatedSDKAvailable() bool { return isolatedSDKAvailable }

type IsolatedOptions struct {
	ClientID         string
	Home             string
	ProxyURL         string
	ExpectedMemberID string
}

// OpenIsolated is an internal provider factory candidate. The caller must
// hold the shared provider/cache owner before invoking it, and retain it
// until Provider.Close and cleanup return. It never authorizes interactively.
func OpenIsolated(ctx context.Context, o IsolatedOptions) (p *Provider, permissions *entitlement.Service, cleanup func(), err error) {
	if ctx == nil {
		return nil, nil, nil, fmt.Errorf("native context required")
	}
	if e := ctx.Err(); e != nil {
		return nil, nil, nil, e
	}
	if !isolatedSDKAvailable {
		return nil, nil, nil, ErrIsolatedSDKUnavailable
	}
	if !filepath.IsAbs(o.Home) || !hubconfig.ValidOAuthClientID(o.ClientID) {
		return nil, nil, nil, fmt.Errorf("invalid isolated provider options")
	}
	client, e := EmbeddedHTTPClient(o.ProxyURL)
	if e != nil {
		return nil, nil, nil, e
	}
	cleanup = client.CloseIdleConnections
	q, e := openIsolatedQuote(ctx, o, client)
	if e != nil {
		cleanup()
		return nil, nil, nil, e
	}
	if e = ctx.Err(); e != nil {
		_ = q.Close()
		cleanup()
		return nil, nil, nil, e
	}
	p = NewProvider(q, true)
	bindDesktopTrades(p)
	return p, NewPermissionService("ws", q, time.Now()), cleanup, nil
}
