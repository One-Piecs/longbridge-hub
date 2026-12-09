//go:build hub_native_sdk

package longbridge

import (
	"context"
	"errors"
	"net/http"
	"strconv"

	"github.com/longbridge/openapi-go/oauth"
	"github.com/longbridge/openapi-go/quote"
)

const isolatedSDKAvailable = true

func openIsolatedQuote(ctx context.Context, o IsolatedOptions, c *http.Client) (*quote.QuoteContext, error) {
	// Compile-time binding to the verified SDK extension. A stock SDK with
	// this build tag fails to compile, rather than silently losing isolation.
	q, e := quote.NewHubCachedQuote(ctx, o.ClientID, o.Home, c, c.Transport.(*http.Transport).Proxy)
	if e == nil {
		if o.ExpectedMemberID != "" && memberID(q) != o.ExpectedMemberID {
			_ = q.Close()
			return nil, ErrMemberMismatch
		}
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

func memberID(q *quote.QuoteContext) string {
	p := q.RawQuoteProfile()
	if p == nil || p.GetMemberId() <= 0 {
		return ""
	}
	return strconv.FormatUint(uint64(p.GetMemberId()), 10)
}

// ResolveMemberID uses the authenticated provider profile, not token claims.
// The caller holds the provider lock; no History is opened.
func ResolveMemberID(ctx context.Context, o IsolatedOptions, c *http.Client) (string, error) {
	q, err := openIsolatedQuote(ctx, o, c)
	if err != nil {
		return "", err
	}
	id := memberID(q)
	if err = q.Close(); err != nil {
		return "", errors.New("member identity session close failed")
	}
	if id == "" {
		return "", ErrMemberMismatch
	}
	return id, nil
}
