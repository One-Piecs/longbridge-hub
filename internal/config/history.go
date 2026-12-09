package config

import (
	"fmt"
	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/internal/authpolicy"
	"strconv"
	"time"
)

const HistoryBasis = "date-v1"

// HistoryPolicy carries data/budget settings independent of HTTP types.
// The legacy file parser still validates the configured reader/admin tokens.
type HistoryPolicy struct {
	Enabled                        bool
	FactorSource, FactorAdminToken string
	Source, Scope, Basis           string
	Guard                          historysync.GuardConfig
}

func ReadFactorAdminConfig(getenv func(string) string, readerToken string) (string, error) {
	permit, token := getenv("LB_HUB_FACTOR_IMPORT_ALLOWED"), getenv("LB_HUB_FACTOR_ADMIN_TOKEN")
	switch permit {
	case "", "0":
		if token != "" {
			return "", fmt.Errorf("factor admin token requires LB_HUB_FACTOR_IMPORT_ALLOWED=1")
		}
		return "", nil
	case "1":
		if !authpolicy.ValidFactorAdminToken(token, readerToken) {
			return "", fmt.Errorf("require distinct LB_HUB_FACTOR_ADMIN_TOKEN (32..256 printable non-space ASCII bytes)")
		}
		return token, nil
	default:
		return "", fmt.Errorf("LB_HUB_FACTOR_IMPORT_ALLOWED must be 0 or 1")
	}
}

// Parse before OAuth or filesystem changes. Limits are owner-defined local
// budgets, not claimed provider entitlements. No implicit live persistence.
func ReadHistoryPolicy(getenv func(string) string, token string) (HistoryPolicy, error) {
	var c HistoryPolicy
	admin, err := ReadFactorAdminConfig(getenv, token)
	if err != nil {
		return c, err
	}
	if admin != "" && getenv("LB_HUB_PERSIST") != "1" {
		return c, fmt.Errorf("factor import requires persistent history")
	}
	switch getenv("LB_HUB_PERSIST") {
	case "", "0":
		return c, nil
	case "1":
	default:
		return c, fmt.Errorf("LB_HUB_PERSIST must be 0 or 1")
	}
	if getenv("LB_HUB_PERSIST_ALLOWED") != "1" {
		return c, fmt.Errorf("verify market data retention rights and set LB_HUB_PERSIST_ALLOWED=1")
	}
	scope := getenv("LB_HUB_DATA_SCOPE")
	if scope == "" || len(scope) > 128 || len(token) < 16 {
		return c, fmt.Errorf("require opaque LB_HUB_DATA_SCOPE and LB_HUB_TOKEN of at least 16 characters")
	}
	// Conservative local defaults, not provider entitlements. Explicit invalid
	// nonempty overrides remain errors; scope and retention opt-in stay mandatory.
	value := func(k, fallback string) string {
		if v := getenv(k); v != "" {
			return v
		}
		return fallback
	}
	requests, e1 := strconv.Atoi(value("LB_HUB_HISTORY_REQUESTS", "6"))
	symbols, e2 := strconv.Atoi(value("LB_HUB_HISTORY_SYMBOLS", "3"))
	window, e3 := time.ParseDuration(value("LB_HUB_HISTORY_WINDOW", "30s"))
	if e1 != nil || e2 != nil || e3 != nil || requests < 1 || requests > 10000 || symbols < 1 || symbols > 100000 || window < time.Millisecond || window > 24*time.Hour || window%time.Millisecond != 0 {
		return c, fmt.Errorf("set positive LB_HUB_HISTORY_REQUESTS, LB_HUB_HISTORY_SYMBOLS and LB_HUB_HISTORY_WINDOW (whole milliseconds, 1ms..24h) within local guard limits")
	}
	c.FactorSource = getenv("LB_HUB_FACTOR_SOURCE")
	if admin != "" && c.FactorSource == "" {
		return c, fmt.Errorf("factor import requires configured factor source")
	}
	c.FactorAdminToken = admin
	if len(c.FactorSource) > 64 {
		return c, fmt.Errorf("LB_HUB_FACTOR_SOURCE exceeds 64 bytes")
	}
	c.Enabled = true
	c.Source, c.Scope, c.Basis = "longbridge", scope, HistoryBasis
	c.Guard = historysync.GuardConfig{Scope: scope, MaxRequests: requests, Window: window, MaxSymbols: symbols}
	return c, nil
}
