package longbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	hubconfig "github.com/One-Piecs/longbridge-hub/v3/internal/config"
)

const registrationURL = "https://openapi.longbridge.com/oauth2/register"

// RegisterDesktopClient creates a public production client for an explicit
// user-initiated authorization. No retry or provider response logging.
func RegisterDesktopClient(ctx context.Context, c *http.Client) (string, error) {
	return registerDesktopClient(ctx, c, registrationURL)
}

func registerDesktopClient(ctx context.Context, c *http.Client, endpoint string) (string, error) {
	payload := map[string]any{
		"client_name":                "OpenBar",
		"redirect_uris":              []string{"http://localhost:60355/callback"},
		"grant_types":                []string{"authorization_code", "refresh_token"},
		"response_types":             []string{"code"},
		"token_endpoint_auth_method": "none",
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return "", errors.New("cannot prepare OAuth registration")
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.Do(req)
	if err != nil {
		return "", errors.New("OAuth registration failed; remote result may be unknown")
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", errors.New("OAuth registration rejected")
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, 65537))
	var v struct {
		ClientID string `json:"client_id"`
	}
	if err != nil || len(b) > 65536 || json.Unmarshal(b, &v) != nil || !hubconfig.ValidOAuthClientID(v.ClientID) {
		return "", errors.New("invalid OAuth registration response")
	}
	return v.ClientID, nil
}
