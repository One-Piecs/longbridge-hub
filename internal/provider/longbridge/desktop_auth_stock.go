//go:build !hub_native_sdk

package longbridge

import (
	"context"
	"net/http"
)

func AuthorizeFresh(context.Context, string, string, *http.Client, func(string)) error {
	return ErrIsolatedSDKUnavailable
}
