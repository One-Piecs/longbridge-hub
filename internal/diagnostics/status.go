// Package diagnostics contains bounded offline and local status checks.
package diagnostics

import (
	"encoding/json"
	"fmt"
	"github.com/One-Piecs/longbridge-hub/v3/internal/entitlement"
	"io"
	"net/http"
	"time"
)

// LocalClient is independent of ambient proxy and redirect policy.
func LocalClient() *http.Client {
	return &http.Client{Transport: &http.Transport{Proxy: nil}, Timeout: 3 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

func DeploymentStatus(client *http.Client, base, token string, out io.Writer) int {
	get := func(path string, auth bool) (map[string]json.RawMessage, error) {
		req, e := http.NewRequest(http.MethodGet, base+path, nil)
		if e != nil {
			return nil, e
		}
		if auth {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, e := client.Do(req)
		if e != nil {
			return nil, e
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 {
			return nil, fmt.Errorf("unexpected status")
		}
		b, e := io.ReadAll(io.LimitReader(resp.Body, 16385))
		if e != nil || len(b) > 16384 {
			return nil, fmt.Errorf("invalid response")
		}
		var v map[string]json.RawMessage
		e = json.Unmarshal(b, &v)
		return v, e
	}
	health, e := get("/health", false)
	if e != nil || len(health) != 1 {
		return 1
	}
	var h string
	if json.Unmarshal(health["status"], &h) != nil || (h != "running" && h != "auth_required") {
		return 1
	}
	v, e := get("/v3/status", true)
	if e != nil {
		return 1
	}
	var s string
	if json.Unmarshal(v["status"], &s) != nil {
		return 1
	}
	switch s {
	case "ok", "closed", "reconcile_required", "auth_required":
	default:
		return 1
	}
	if (h == "auth_required") != (s == "auth_required") {
		return 1
	}
	for _, k := range []string{"clients", "desired_symbols", "upstream_symbols", "limit", "epoch"} {
		var n int64
		raw := v[k]
		if len(raw) == 0 || string(raw) == "null" || json.Unmarshal(raw, &n) != nil || n < 0 {
			return 1
		}
	}
	if json.NewEncoder(out).Encode(map[string]any{"process_liveness": true, "authenticated_status": s, "provider_checked": false, "market_data_ready": false}) != nil {
		return 1
	}
	if s == "ok" {
		return 0
	}
	return 2
}

func ReadLocalPermissions(c *http.Client, base, token string, out io.Writer) int {
	req, e := http.NewRequest("GET", base+"/health?permissions=1", nil)
	if e != nil {
		return 1
	}
	req.Header.Set("Authorization", "Bearer "+token)
	r, e := c.Do(req)
	if e != nil {
		return 1
	}
	defer r.Body.Close()
	if r.StatusCode != 200 {
		return 1
	}
	b, e := io.ReadAll(io.LimitReader(r.Body, 262145))
	if e != nil || len(b) > 262144 {
		return 1
	}
	var v struct {
		Status      string               `json:"status"`
		Permissions entitlement.Snapshot `json:"permissions"`
	}
	if json.Unmarshal(b, &v) != nil {
		return 1
	}
	p := v.Permissions
	if p.MarketDataVerified || p.ProviderRequestPerformed || p.Packages == nil || p.Markets == nil {
		return 1
	}
	switch p.State {
	case "auth_required":
		if v.Status != "auth_required" || p.Source != "none" {
			return 1
		}
	case "unknown", "profile_reported":
		if v.Status != "running" {
			return 1
		}
		if p.Source != "none" && p.Source != "sdk_startup_profile" && p.Source != "sdk_raw_profile" {
			return 1
		}
		if p.State == "profile_reported" {
			if p.Source == "none" {
				return 1
			}
			if _, e := time.Parse(time.RFC3339Nano, p.ObservedAt); e != nil {
				return 1
			}
		}
	default:
		return 1
	}
	if json.NewEncoder(out).Encode(v) != nil {
		return 1
	}
	if p.State == "profile_reported" {
		return 0
	}
	return 2
}
