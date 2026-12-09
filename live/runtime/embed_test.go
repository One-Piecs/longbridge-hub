package runtime

import (
	"context"
	"errors"
	"github.com/One-Piecs/longbridge-hub/v3/owner"
	"github.com/One-Piecs/longbridge-hub/v3/persist"
	"github.com/longbridge/openapi-go/config"
	"github.com/longbridge/openapi-go/quote"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestEmbeddedRuntimeRejectsMissingFactory(t *testing.T) {
	v := map[string]string{"LB_HUB_DATA": t.TempDir(), "LB_HUB_TOKEN": "embedded-fixture-token", "LB_CLIENT_ID": "fixture"}
	if _, e := New(Config{Values: v}); e == nil {
		t.Fatal("implicit SDK factory admitted")
	}
	delete(v, "LB_CLIENT_ID")
	v["LB_HUB_LAN_LISTEN"] = "192.168.1.1:44431"
	if _, e := New(Config{Values: v}); e == nil {
		t.Fatal("LAN admitted")
	}
}

func TestEmbeddedRuntimeLifecycle(t *testing.T) {
	ln, e := net.Listen("tcp4", "127.0.0.1:44131")
	if e != nil {
		t.Fatal(e)
	}
	ln.Close()
	t.Setenv("LB_HUB_TOKEN", "host-token-untouched")
	t.Setenv("HTTPS_PROXY", "http://host-proxy.invalid:8080")
	defaultClient := http.DefaultClient
	dir := t.TempDir()
	v := map[string]string{"LB_HUB_DATA": dir, "LB_HUB_TOKEN": "embedded-fixture-token", "LB_CLIENT_ID": "fixture"}
	calls := 0
	factory := func(ctx context.Context, o QuoteOptions) (*quote.QuoteContext, string, func(), error) {
		calls++
		if o.ClientID != "fixture" || o.ProxyURL != "" {
			t.Error("unexpected injected values")
		}
		// Owner/port acquired before the factory is invoked.
		if l, e := net.Listen("tcp4", "127.0.0.1:44131"); e == nil {
			l.Close()
			t.Error("port not reserved")
		}
		return nil, "", nil, ErrAuthRequired
	}
	r, e := New(Config{Values: v, QuoteFactory: factory})
	if e != nil {
		t.Fatal(e)
	}
	v["LB_CLIENT_ID"] = "changed"
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	defer r.Close(ctx)
	if e = r.Start(ctx); e != nil {
		t.Fatal(e)
	}
	if r.Status().State != "auth_required" || calls != 1 {
		t.Fatal(r.Status(), calls)
	}
	tr := &http.Transport{Proxy: nil}
	defer tr.CloseIdleConnections()
	client := &http.Client{Transport: tr, Timeout: time.Second}
	req, _ := http.NewRequestWithContext(ctx, "GET", r.Status().Address+"/v3/status", nil)
	req.Header.Set("Authorization", "Bearer embedded-fixture-token")
	resp, e := client.Do(req)
	if e != nil {
		t.Fatal(e)
	}
	body, e := io.ReadAll(resp.Body)
	resp.Body.Close()
	if e != nil || resp.StatusCode != 200 || !strings.Contains(string(body), "auth_required") {
		t.Fatal(resp.StatusCode, string(body), e)
	}
	req, _ = http.NewRequestWithContext(ctx, "GET", r.Status().Address+"/v3/status", nil)
	req.Header.Set("Authorization", "Bearer host-token-untouched")
	resp, e = client.Do(req)
	if e != nil {
		t.Fatal(e)
	}
	resp.Body.Close()
	if resp.StatusCode != 401 {
		t.Fatal("host token admitted")
	}
	tr.CloseIdleConnections()
	if os.Getenv("LB_HUB_TOKEN") != "host-token-untouched" || os.Getenv("HTTPS_PROXY") != "http://host-proxy.invalid:8080" || http.DefaultClient != defaultClient {
		t.Fatal("host globals changed")
	}
	second, e := New(Config{Values: map[string]string{"LB_HUB_DATA": t.TempDir(), "LB_HUB_TOKEN": "second-fixture-token", "LB_CLIENT_ID": "fixture"}, QuoteFactory: factory})
	if e != nil {
		t.Fatal(e)
	}
	if e = second.Start(ctx); e == nil || calls != 1 {
		t.Fatal("competing owner reached SDK")
	}
	if e = r.Close(ctx); e != nil {
		t.Fatal(e)
	}
	if r.Status().State != "closed" {
		t.Fatal(r.Status())
	}
	if e = r.Start(ctx); e == nil {
		t.Fatal("closed runtime reused")
	}
	ln, e = net.Listen("tcp4", "127.0.0.1:44131")
	if e != nil {
		t.Fatal("port not released", e)
	}
	ln.Close()
	if _, e = os.Stat(filepath.Join(dir, "market.db")); !os.IsNotExist(e) {
		t.Fatal("offline runtime created DB")
	}
}

type denyTransport struct{ calls atomic.Int32 }

func (t *denyTransport) RoundTrip(*http.Request) (*http.Response, error) {
	t.calls.Add(1)
	return nil, errors.New("offline fixture: unexpected upstream request")
}

func TestEmbeddedPersistentRuntimeOffline(t *testing.T) {
	dir := t.TempDir()
	d := &denyTransport{}
	client := &http.Client{Transport: d, Timeout: time.Second}
	var cleaned atomic.Bool
	factory := func(ctx context.Context, o QuoteOptions) (*quote.QuoteContext, string, func(), error) {
		// Synthetic HTTP-only context: stock SDK creates it without network
		// or lazy WS. No provider request or permission claim.
		q, e := quote.NewFromCfg(&config.Config{Client: client, QuoteTransport: "http", AppKey: "fixture", AppSecret: "fixture", AccessToken: "fixture"})
		return q, "http", func() { cleaned.Store(true) }, e
	}
	cfg := Config{Values: map[string]string{"LB_HUB_DATA": dir, "LB_HUB_TOKEN": "persistent-fixture-token", "LB_CLIENT_ID": "fixture", "LB_HUB_PERSIST": "1", "LB_HUB_PERSIST_ALLOWED": "1", "LB_HUB_DATA_SCOPE": "embedded-fixture"}, QuoteFactory: factory}
	r, e := New(cfg)
	if e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	defer r.Close(ctx)
	if e = r.Start(ctx); e != nil {
		t.Fatal(e)
	}
	if r.Status().State != "ok" {
		t.Fatal(r.Status())
	}
	if _, e = os.Stat(filepath.Join(dir, "market.db")); e != nil {
		t.Fatal(e)
	}
	tr := &http.Transport{Proxy: nil}
	defer tr.CloseIdleConnections()
	local := &http.Client{Transport: tr, Timeout: time.Second}
	req, _ := http.NewRequestWithContext(ctx, "GET", r.Status().Address+"/v3/deployment-capabilities", nil)
	req.Header.Set("Authorization", "Bearer persistent-fixture-token")
	resp, e := local.Do(req)
	if e != nil {
		t.Fatal(e)
	}
	body, e := io.ReadAll(resp.Body)
	resp.Body.Close()
	if e != nil || resp.StatusCode != 200 || !strings.Contains(string(body), "\"persistence\":true") || !strings.Contains(string(body), "\"schema_version\":6") {
		t.Fatal(resp.StatusCode, string(body), e)
	}
	if d.calls.Load() != 0 {
		t.Fatal("startup requested provider data")
	}
	if _, e = owner.Acquire(dir); e == nil {
		t.Fatal("owner lock not held")
	}
	if e = r.Close(ctx); e != nil {
		t.Fatal(e)
	}
	if !cleaned.Load() {
		t.Fatal("factory cleanup not complete")
	}
	lock, e := owner.Acquire(dir)
	if e != nil {
		t.Fatal("owner retained", e)
	}
	defer lock.Release()
	store, e := persist.Open(filepath.Join(dir, "market.db"))
	if e != nil {
		t.Fatal("database could not reopen", e)
	}
	if e = store.Close(); e != nil {
		t.Fatal(e)
	}
	if d.calls.Load() != 0 {
		t.Fatal("shutdown requested provider data")
	}
}

func TestEmbeddedCloseTimeoutRetainsOwner(t *testing.T) {
	dir := t.TempDir()
	entered, release := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	factory := func(ctx context.Context, o QuoteOptions) (*quote.QuoteContext, string, func(), error) {
		close(entered)
		<-release
		return nil, "", nil, ctx.Err()
	}
	r, e := New(Config{Values: map[string]string{"LB_HUB_DATA": dir, "LB_HUB_TOKEN": "timeout-fixture-token", "LB_CLIENT_ID": "fixture"}, QuoteFactory: factory})
	if e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	start := make(chan error, 1)
	go func() { start <- r.Start(ctx) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("factory not entered")
	}
	short, stop := context.WithTimeout(context.Background(), 50*time.Millisecond)
	e = r.Close(short)
	stop()
	if !errors.Is(e, context.DeadlineExceeded) || r.Status().State != "closing" {
		t.Fatal(e, r.Status())
	}
	select {
	case <-r.Done():
		t.Fatal("premature done")
	default:
	}
	if lock, e := owner.Acquire(dir); e == nil {
		lock.Release()
		t.Fatal("owner released during blocked startup")
	}
	close(release)
	select {
	case <-r.Done():
	case <-ctx.Done():
		t.Fatal("runtime did not exit")
	}
	if e = <-start; e == nil {
		t.Fatal("canceled start reported ready")
	}
	lock, e := owner.Acquire(dir)
	if e != nil {
		t.Fatal(e)
	}
	lock.Release()
}

func TestServerDrainWaitsForHandler(t *testing.T) {
	ln, e := net.Listen("tcp4", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	go func() {
		done <- serveLocal(ctx, ln, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			close(entered)
			<-r.Context().Done()
			<-release
		}))
	}()
	tr := &http.Transport{Proxy: nil}
	defer tr.CloseIdleConnections()
	client := &http.Client{Transport: tr, Timeout: 10 * time.Second}
	go func() {
		resp, e := client.Get("http://" + ln.Addr().String())
		if e == nil {
			resp.Body.Close()
		}
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("handler never entered")
	}
	cancel()
	select {
	case <-done:
		t.Fatal("server returned before handler release")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	select {
	case e := <-done:
		if e != nil {
			t.Fatal(e)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("server did not drain")
	}
}
