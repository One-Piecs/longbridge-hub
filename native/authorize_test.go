package native

import (
	"context"
	"errors"
	"testing"

	lbprovider "github.com/One-Piecs/longbridge-hub/v3/internal/provider/longbridge"
	"github.com/One-Piecs/longbridge-hub/v3/owner"
)

func TestDesktopAuthorizationOwnerGuard(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	open := func(string) { t.Fatal("unexpected authorization browser") }
	if _, err := AuthorizeDesktop(nil, "", open); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := AuthorizeDesktop(ctx, "", open); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if !lbprovider.IsolatedSDKAvailable() {
		if _, err := AuthorizeDesktop(context.Background(), "", open); !errors.Is(err, ErrAuthorizedUnavailable) {
			t.Fatal(err)
		}
		return
	}
	dir, err := owner.DefaultProviderLockDir()
	if err != nil {
		t.Fatal(err)
	}
	lock, err := owner.AcquireProvider(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Release()
	if _, err = AuthorizeDesktop(context.Background(), "", open); !errors.Is(err, ErrOwnerHeld) {
		t.Fatal(err)
	}
}
