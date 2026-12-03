package hub

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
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
	return registerOAuthClient(ctx, callbackPort, region, upstreamProxy, "longbridge-hub")
}

func registerOAuthClient(ctx context.Context, callbackPort int, region, upstreamProxy, clientName string) (string, error) {
	hostname, err := os.Hostname()
	if err != nil || hostname == "" {
		hostname = "localhost"
	}
	name := cmp.Or(clientName, "longbridge-hub")
	payload := map[string]any{
		"client_name":   fmt.Sprintf("%s (%s)", name, hostname),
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

// AuthorizeOAuth ensures a PKCE OAuth client exists, saves clientId if OAuthConfigPath is set,
// completes interactive browser authorization (or loads/refreshes an existing token), and returns
// the authorized OAuth client and clientID.
func AuthorizeOAuth(ctx context.Context, cfg HubConfig, clientName string, onOpenURL func(string)) (*oauth.OAuth, string, error) {
	clientID := cfg.OAuthClientID
	if clientID == "" && cfg.OAuthConfigPath != "" {
		clientID = ReadSavedOAuthClientID(cfg.OAuthConfigPath)
	}
	callbackPort := cmp.Or(cfg.OAuthCallbackPort, 60355)
	if clientID == "" {
		registered, err := registerOAuthClient(ctx, callbackPort, cfg.Region, cfg.UpstreamProxy, clientName)
		if err != nil {
			return nil, "", err
		}
		if cfg.OAuthConfigPath != "" {
			if err := SaveOAuthClientID(cfg.OAuthConfigPath, registered); err != nil {
				return nil, "", err
			}
		}
		clientID = registered
	}

	o := newOAuthClient(clientID, callbackPort, cfg.Region)
	if onOpenURL != nil {
		o = o.OnOpenURL(onOpenURL)
	}
	if err := o.Build(WithOAuthHTTPClient(ctx, cfg.UpstreamProxy)); err != nil {
		return nil, "", err
	}
	return o, clientID, nil
}

// LogoutOAuth revokes (best-effort) and clears any cached OAuth token and removes oauthConfigPath.
func LogoutOAuth(ctx context.Context, oauthConfigPath string, callbackPort int, region, upstreamProxy string) error {
	if oauthConfigPath == "" {
		return nil
	}
	clientID := ReadSavedOAuthClientID(oauthConfigPath)
	if clientID != "" {
		port := cmp.Or(callbackPort, 60355)
		if o, err := buildOAuthNonInteractive(ctx, clientID, port, region, upstreamProxy); err == nil {
			revokeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			_ = o.Revoke(WithOAuthHTTPClient(revokeCtx, upstreamProxy))
			cancel()
			_ = o.Clear()
		} else {
			_ = newOAuthClient(clientID, port, region).Clear()
		}
	}
	if err := os.Remove(oauthConfigPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// HasSavedOAuthToken reports whether oauthConfigPath holds a saved clientId whose token file exists.
func HasSavedOAuthToken(oauthConfigPath string) bool {
	if oauthConfigPath == "" {
		return false
	}
	clientID := ReadSavedOAuthClientID(oauthConfigPath)
	if clientID == "" {
		return false
	}
	info, err := os.Stat(ResolveOAuthTokenPath(clientID, ""))
	return err == nil && !info.IsDir()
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
