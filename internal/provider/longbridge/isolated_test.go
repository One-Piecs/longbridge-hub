package longbridge

import (
	"context"
	"errors"
	"net/http"
	"os"
	"testing"
)

func TestIsolatedProviderFailClosed(t *testing.T) {
	ctx := context.Background()
	opts := IsolatedOptions{ClientID: "fixture", Home: t.TempDir()}
	t.Setenv("LONGBRIDGE_ENV", "staging")
	t.Setenv("HTTPS_PROXY", "http://host-proxy.invalid:8080")
	hostClient, hostTransport := http.DefaultClient, http.DefaultTransport
	p, perm, cleanup, err := OpenIsolated(ctx, opts)
	want := ErrIsolatedSDKUnavailable
	if isolatedSDKAvailable {
		want = ErrAuthRequired
	}
	if !errors.Is(err, want) || p != nil || perm != nil || cleanup != nil {
		t.Fatal("unexpected factory result", err)
	}
	if http.DefaultClient != hostClient || http.DefaultTransport != hostTransport || os.Getenv("LONGBRIDGE_ENV") != "staging" || os.Getenv("HTTPS_PROXY") != "http://host-proxy.invalid:8080" {
		t.Fatal("host configuration mutated")
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, _, err = OpenIsolated(cancelled, opts); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
