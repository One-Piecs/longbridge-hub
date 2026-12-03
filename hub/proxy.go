package hub

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"golang.org/x/oauth2"
)

// NormalizeUpstreamProxy validates and normalizes an upstream proxy URL.
// Bare host:port values and socks5h:// are normalized to socks5:// (Go's
// net/http and gorilla/websocket SOCKS5 dialers resolve hostnames remotely on
// the proxy, and gorilla/websocket only recognizes the "socks5" scheme).
func NormalizeUpstreamProxy(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", nil
	}
	if !strings.Contains(trimmed, "://") {
		trimmed = "socks5://" + trimmed
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return "", fmt.Errorf("invalid proxy URL %q: %w", raw, err)
	}
	scheme := strings.ToLower(parsed.Scheme)
	switch scheme {
	case "socks5", "socks5h":
		scheme = "socks5"
	case "http", "https":
	default:
		return "", fmt.Errorf("unsupported proxy scheme %q (use socks5, socks5h, http, or https)", parsed.Scheme)
	}
	if parsed.Host == "" || parsed.Hostname() == "" {
		return "", fmt.Errorf("invalid proxy URL %q: missing host", raw)
	}
	parsed.Scheme = scheme
	return parsed.String(), nil
}

// RedactProxyURL returns a log-safe proxy URL with any password replaced.
func RedactProxyURL(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return "<invalid-proxy-url>"
	}
	return parsed.Redacted()
}

// NewUpstreamHTTPClient builds an *http.Client configured to route through
// proxyRaw when non-empty, or inheriting http.DefaultTransport otherwise.
func NewUpstreamHTTPClient(proxyRaw string, timeout time.Duration) (*http.Client, error) {
	var transport *http.Transport
	if base, ok := http.DefaultTransport.(*http.Transport); ok && base != nil {
		transport = base.Clone()
	} else {
		transport = &http.Transport{}
	}
	transport.IdleConnTimeout = 60 * time.Second
	if proxyRaw != "" {
		parsed, err := url.Parse(proxyRaw)
		if err != nil {
			return nil, fmt.Errorf("parse upstream proxy %q: %w", RedactProxyURL(proxyRaw), err)
		}
		transport.Proxy = http.ProxyURL(parsed)
	}
	return &http.Client{
		Timeout:   timeout,
		Transport: transport,
	}, nil
}

// WithOAuthHTTPClient attaches a proxy-configured *http.Client to ctx for
// golang.org/x/oauth2 and Longbridge's oauth package when proxyRaw is set.
func WithOAuthHTTPClient(ctx context.Context, proxyRaw string) context.Context {
	if proxyRaw == "" {
		return ctx
	}
	cli, err := NewUpstreamHTTPClient(proxyRaw, 30*time.Second)
	if err != nil {
		return ctx
	}
	return context.WithValue(ctx, oauth2.HTTPClient, cli)
}

// ApplyUpstreamProxyProcessWide configures process-level proxy settings at startup
// so libraries that rely on http.ProxyFromEnvironment (such as gorilla/websocket
// in openapi-protocol) or http.DefaultClient (such as background OAuth token
// refreshes) route through proxyRaw.
func ApplyUpstreamProxyProcessWide(proxyRaw string) error {
	if proxyRaw == "" {
		return nil
	}
	parsed, err := url.Parse(proxyRaw)
	if err != nil {
		return fmt.Errorf("parse upstream proxy %q: %w", RedactProxyURL(proxyRaw), err)
	}
	for _, key := range []string{
		"HTTPS_PROXY", "HTTP_PROXY", "ALL_PROXY",
		"https_proxy", "http_proxy", "all_proxy",
	} {
		if err := os.Setenv(key, proxyRaw); err != nil {
			return err
		}
	}
	if t, ok := http.DefaultTransport.(*http.Transport); ok {
		cloned := t.Clone()
		cloned.Proxy = http.ProxyURL(parsed)
		http.DefaultTransport = cloned
	}
	return nil
}
