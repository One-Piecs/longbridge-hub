package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime"
	"time"

	"github.com/longbridge/openapi-go/oauth"
)

const (
	oauthRegisterPath = "/oauth2/register"
)

func oauthBaseEndpoint(region string) string {
	if os.Getenv("LONGBRIDGE_ENV") == "staging" {
		return "https://openapi-global.longbridge.xyz"
	}
	if region == "cn" {
		return "https://openapi.longbridge.cn"
	}
	return "https://openapi.longbridge.com"
}

func newOAuthClient(clientID string, callbackPort int, region string) *oauth.OAuth {
	if os.Getenv("LONGBRIDGE_ENV") != "staging" && region == "cn" {
		return oauth.NewWithBaseURL(clientID, "https://openapi.longbridge.cn").
			WithCallbackPort(callbackPort)
	}
	return oauth.New(clientID).
		WithCallbackPort(callbackPort)
}

// RegisterOAuthClient registers a public PKCE OAuth 2.0 client with Longbridge OpenAPI.
func RegisterOAuthClient(ctx context.Context, callbackPort int, region, upstreamProxy string) (string, error) {
	hostname, err := os.Hostname()
	if err != nil || hostname == "" {
		hostname = "localhost"
	}
	payload := map[string]any{
		"client_name":   fmt.Sprintf("longbridge-hub (%s)", hostname),
		"redirect_uris": []string{fmt.Sprintf("http://localhost:%d/callback", callbackPort)},
		"grant_types":   []string{"authorization_code", "refresh_token"},
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, oauthBaseEndpoint(region)+oauthRegisterPath, bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")

	client, err := NewUpstreamHTTPClient(upstreamProxy, 30*time.Second)
	if err != nil {
		return "", err
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
	if err != nil {
		return "", err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("OAuth client registration failed (%d): %s", resp.StatusCode, string(respBody))
	}

	var parsed struct {
		ClientID string `json:"client_id"`
	}
	if err := json.Unmarshal(respBody, &parsed); err != nil {
		return "", err
	}
	if parsed.ClientID == "" {
		return "", fmt.Errorf("OAuth registration response missing client_id")
	}
	return parsed.ClientID, nil
}

// RunAuth performs interactive OAuth 2.0 authorization, verifies read-only QuoteContext
// metadata/packages, and saves clientId to cfg.OAuthConfigPath.
func RunAuth(ctx context.Context, cfg HubConfig, out io.Writer) error {
	clientID := cfg.OAuthClientID
	if clientID == "" {
		fmt.Fprintf(out, "[longbridge-hub:auth] Registering new OAuth 2.0 client (callback port %d)...\n", cfg.OAuthCallbackPort)
		registered, err := RegisterOAuthClient(ctx, cfg.OAuthCallbackPort, cfg.Region, cfg.UpstreamProxy)
		if err != nil {
			return err
		}
		if err := SaveOAuthClientID(cfg.OAuthConfigPath, registered); err != nil {
			return err
		}
		clientID = registered
		fmt.Fprintf(out, "[longbridge-hub:auth] Saved client_id=%s to %s\n", clientID, cfg.OAuthConfigPath)
	} else {
		fmt.Fprintf(out, "[longbridge-hub:auth] Using existing OAuth client_id=%s\n", clientID)
	}

	o := newOAuthClient(clientID, cfg.OAuthCallbackPort, cfg.Region).
		OnOpenURL(func(authURL string) {
			fmt.Fprintln(out)
			fmt.Fprintln(out, "=== Open this URL in your browser to authorize longbridge-hub ===")
			fmt.Fprintln(out, authURL)
			fmt.Fprintln(out)
			if runtime.GOOS == "linux" {
				hostname, _ := os.Hostname()
				if hostname == "" {
					hostname = "server"
				}
				user := os.Getenv("USER")
				if user == "" {
					user = "user"
				}
				port := cfg.OAuthCallbackPort
				fmt.Fprintf(
					out,
					"If running on a headless remote host, forward the callback port from your laptop:\n  ssh -L %d:127.0.0.1:%d %s@%s\n\n",
					port, port, user, hostname,
				)
			}
		})

	if err := o.Build(WithOAuthHTTPClient(ctx, cfg.UpstreamProxy)); err != nil {
		return err
	}

	authCfg := cfg
	authCfg.AuthMode = "oauth"
	authCfg.OAuthClientID = clientID
	upstream := NewLongbridgeUpstream(authCfg)
	defer upstream.Close()

	meta := upstream.InitWithOAuth(ctx, o)
	if !meta.Ready {
		return fmt.Errorf("upstream initialization failed (%s): %s", meta.Status, meta.Reason)
	}

	var memberID int64
	if meta.MemberID != nil {
		memberID = *meta.MemberID
	}
	fmt.Fprintln(out, "[longbridge-hub:auth] Authorization verified!")
	fmt.Fprintf(out, "  Token Path : %s\n", ResolveOAuthTokenPath(clientID, ""))
	fmt.Fprintf(out, "  Member ID  : %d\n", memberID)
	fmt.Fprintf(out, "  Quote Level: %s\n", meta.QuoteLevel)
	fmt.Fprintln(out, "  Activated Quote Packages:")
	for _, pkg := range meta.Packages {
		fmt.Fprintf(out, "    - %s (%s) expires %s\n", pkg.Key, pkg.Name, pkg.EndAt)
	}
	return nil
}
