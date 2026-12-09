package native

import (
	"context"
	"errors"
	"path/filepath"
	"time"

	lbprovider "github.com/One-Piecs/longbridge-hub/v3/internal/provider/longbridge"
	"github.com/One-Piecs/longbridge-hub/v3/owner"
)

// AuthorizeDesktop registers a fresh production public client and completes
// the SDK's browser PKCE flow. It must be called explicitly after the old
// Engine has drained. The short-lived OAuth loopback callback is not a
// market-data listener. No token is returned, and no history is opened.
// The callback must hand off the URL promptly and must not log it.
func AuthorizeDesktop(ctx context.Context, proxyURL string, open func(string)) (string, error) {
	if ctx == nil || open == nil {
		return "", ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if !lbprovider.IsolatedSDKAvailable() {
		return "", ErrAuthorizedUnavailable
	}
	dir, err := owner.DefaultProviderLockDir()
	if err != nil {
		return "", err
	}
	lock, err := owner.AcquireProvider(dir)
	if err != nil {
		return "", err
	}
	defer lock.Release()
	client, err := lbprovider.EmbeddedHTTPClient(proxyURL)
	if err != nil {
		return "", ErrInvalid
	}
	defer client.CloseIdleConnections()
	call, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	id, err := lbprovider.RegisterDesktopClient(call, client)
	if err != nil {
		return "", err
	}
	if err = lbprovider.AuthorizeFresh(call, id, filepath.Dir(dir), client, open); err != nil {
		if call.Err() != nil {
			return "", call.Err()
		}
		return "", errors.New("desktop OAuth authorization failed")
	}
	if !lbprovider.CachedOAuthUsable(filepath.Dir(dir), id, time.Now()) {
		return "", errors.New("desktop OAuth cache verification failed")
	}
	return id, nil
}
