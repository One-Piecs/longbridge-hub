package runtime

import (
	"fmt"
	"net/http"
	"net/url"
	"os"
	"time"

	lbprovider "github.com/One-Piecs/longbridge-hub/v3/internal/provider/longbridge"
	"github.com/longbridge/openapi-go/config"
)

func readUpstreamProxy(getenv func(string) string) (*url.URL, error) {
	return lbprovider.ReadProxy(getenv)
}
func upstreamHTTPClient(u *url.URL, timeout time.Duration) *http.Client {
	return lbprovider.HTTPClient(u, timeout)
}
func embeddedHTTPClient(proxyURL string) (*http.Client, error) {
	return lbprovider.EmbeddedHTTPClient(proxyURL)
}

// Call only in a dedicated CLI process before any provider/OAuth work.
// SDK v0.33.0 REST uses Config.Client; protocol go/v0.5.0 wss uses
// http.ProxyFromEnvironment. OAuth refresh uses http.DefaultClient.
func applyUpstreamProxy(u *url.URL) error {
	if u == nil {
		return nil
	}
	for _, k := range []string{"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"} {
		if e := os.Setenv(k, u.String()); e != nil {
			return fmt.Errorf("cannot apply upstream proxy")
		}
	}
	for _, k := range []string{"NO_PROXY", "no_proxy"} {
		if e := os.Unsetenv(k); e != nil {
			return fmt.Errorf("cannot apply upstream proxy")
		}
	}
	// net/http caches the environment on first access. Refuse a stale or
	// bypassed configuration rather than silently connecting directly.
	req, _ := http.NewRequest("GET", "https://openapi.longbridge.com", nil)
	got, e := http.ProxyFromEnvironment(req)
	if e != nil || got == nil || got.String() != u.String() {
		return fmt.Errorf("upstream proxy environment already initialized differently")
	}
	http.DefaultClient = upstreamHTTPClient(u, 30*time.Second)
	return nil
}

func configureSDKProxy(cfg *config.Config, u *url.URL) error {
	if u == nil {
		return nil
	}
	// The protocol SDK supports raw TCP schemes too, which would bypass
	// HTTP proxy settings. Restrict explicitly proxied mode to HTTPS/WSS.
	httpURL := cfg.HttpURL
	if httpURL == "" {
		httpURL = "https://openapi.longbridge.com"
	}
	quoteURL := cfg.QuoteUrl
	if quoteURL == "" {
		quoteURL = "wss://openapi-quote.longbridge.com/v2"
	}
	for i, raw := range []string{httpURL, quoteURL} {
		v, e := url.Parse(raw)
		if e != nil || v.Hostname() == "" || v.User != nil || (i == 0 && v.Scheme != "https") || (i == 1 && v.Scheme != "wss") {
			return fmt.Errorf("proxied SDK requires HTTPS and WSS endpoints")
		}
		v.Scheme = "https"
		req := &http.Request{URL: v}
		got, e := http.ProxyFromEnvironment(req)
		if e != nil || got == nil || got.String() != u.String() {
			return fmt.Errorf("SDK endpoint would bypass configured proxy")
		}
	}
	cfg.Client = upstreamHTTPClient(u, cfg.HTTPTimeout)
	return nil
}
