package native

import (
	"context"
	"path/filepath"
	"time"

	hubconfig "github.com/One-Piecs/longbridge-hub/v3/internal/config"
	lbprovider "github.com/One-Piecs/longbridge-hub/v3/internal/provider/longbridge"
	"github.com/One-Piecs/longbridge-hub/v3/owner"
)

// ResolveDesktopMember obtains the authenticated quote-profile member ID.
// It is a provider-reported identifier, not a credential or an entitlement
// certificate. Call only after draining an old owner. No history is opened.
func ResolveDesktopMember(ctx context.Context, id, proxyURL string) (string, error) {
	if ctx == nil || !hubconfig.ValidOAuthClientID(id) {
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
	call, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	member, err := lbprovider.ResolveMemberID(call, lbprovider.IsolatedOptions{ClientID: id, Home: filepath.Dir(dir)}, client)
	if err != nil {
		return "", err
	}
	if !validMemberID(member) {
		return "", ErrMemberMismatch
	}
	return member, nil
}
