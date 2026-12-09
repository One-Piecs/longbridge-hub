//go:build !hub_native_sdk

package longbridge

import (
	"context"
	"github.com/longbridge/openapi-go/quote"
	"net/http"
)

const isolatedSDKAvailable = false

func openIsolatedQuote(context.Context, IsolatedOptions, *http.Client) (*quote.QuoteContext, error) {
	return nil, ErrIsolatedSDKUnavailable
}

func ResolveMemberID(context.Context, IsolatedOptions, *http.Client) (string, error) {
	return "", ErrIsolatedSDKUnavailable
}
