//go:build hub_native_sdk

package longbridge

import (
	"context"
	"net/http"

	"github.com/longbridge/openapi-go/oauth"
)

func AuthorizeFresh(ctx context.Context, id, home string, c *http.Client, open func(string)) error {
	return oauth.HubAuthorizeFresh(ctx, id, home, c, open)
}
