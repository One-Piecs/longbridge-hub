//go:build hub_native_sdk

package longbridge

import (
	"context"
	"errors"
	"net/http"

	"github.com/longbridge/openapi-go/oauth"
	"github.com/longbridge/openapi-go/quote"
)

const isolatedSDKAvailable = true

func openIsolatedQuote(ctx context.Context, o IsolatedOptions, c *http.Client) (*quote.QuoteContext, error) {
	// Compile-time binding to the verified SDK extension. A stock SDK with
	// this build tag fails to compile, rather than silently losing isolation.
	q, e := quote.NewHubCachedQuote(ctx, o.ClientID, o.Home, c, c.Transport.(*http.Transport).Proxy)
	if e == nil {
		return q, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if errors.Is(e, oauth.ErrNoToken) {
		return nil, ErrAuthRequired
	}
	// Do not return SDK errors that could include credential or proxy data.
	return nil, errors.New("isolated quote startup failed")
}
