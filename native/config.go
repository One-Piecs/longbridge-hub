// Package native is the in-process, transport-free Hub client API.
// No HTTP listener, bearer token or SDK object is part of its contract.
package native

import (
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	hubconfig "github.com/One-Piecs/longbridge-hub/v3/internal/config"
	"github.com/One-Piecs/longbridge-hub/v3/internal/engine"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

type QuotePolicy = hub.QuotePolicy

func DefaultQuotePolicy() QuotePolicy { return hub.DefaultQuotePolicy() }

// Config is copied by New. No market settings or credentials are inherited
// from the process environment. DataDir must be absolute. The OS user home
// supplies the same provider owner location as standalone Hub.
type Config struct {
	// ExpectedMemberID, when set, is verified against the authenticated quote
	// profile before opening any history. Never derive it from ClientID.
	ExpectedMemberID string
	DataDir          string
	ClientID         string
	ProxyURL         string
	QuotePolicy      QuotePolicy
	History          HistoryConfig
}

// RetentionAllowed is an explicit owner assertion of retention rights.
// Zero HistoryConfig disables persistence. Factor writes are not exposed.
type HistoryConfig struct {
	Enabled          bool
	RetentionAllowed bool
	Scope            string
	MaxRequests      int
	MaxSymbols       int
	Window           time.Duration
	FactorSource     string
}

func DefaultHistoryConfig(scope string) HistoryConfig {
	return HistoryConfig{Enabled: true, Scope: scope, MaxRequests: 6, MaxSymbols: 3, Window: 30 * time.Second}
}

func options(c Config) (engine.Options, error) {
	if !filepath.IsAbs(c.DataDir) || strings.ContainsRune(c.DataDir, 0) {
		return engine.Options{}, ErrInvalid
	}
	if c.ClientID != "" && !hubconfig.ValidOAuthClientID(c.ClientID) {
		return engine.Options{}, ErrInvalid
	}
	if c.ExpectedMemberID != "" && (!validMemberID(c.ExpectedMemberID) || c.ClientID == "") {
		return engine.Options{}, ErrInvalid
	}
	if c.ClientID == "" && c.ProxyURL != "" {
		return engine.Options{}, ErrInvalid
	}
	p := c.QuotePolicy
	if p == (QuotePolicy{}) {
		p = DefaultQuotePolicy()
	}
	if e := p.Validate(); e != nil {
		return engine.Options{}, e
	}
	o := engine.Options{DataDir: filepath.Clean(c.DataDir), QuotePolicy: p}
	h := c.History
	if !h.Enabled {
		if h != (HistoryConfig{}) {
			return engine.Options{}, ErrInvalid
		}
		return o, nil
	}
	if !h.RetentionAllowed || strings.TrimSpace(h.Scope) != h.Scope || strings.ContainsAny(h.Scope, "\x00\r\n") || len(h.FactorSource) > 64 || strings.TrimSpace(h.FactorSource) != h.FactorSource || strings.ContainsAny(h.FactorSource, "\x00\r\n") {
		return engine.Options{}, ErrInvalid
	}
	guard := historysync.GuardConfig{Scope: h.Scope, MaxRequests: h.MaxRequests, MaxSymbols: h.MaxSymbols, Window: h.Window}
	if e := storage.HistoryBudget(guard).Validate(); e != nil {
		return engine.Options{}, ErrInvalid
	}
	o.HistoryEnabled = true
	o.Source = "longbridge"
	o.Scope = h.Scope
	o.Basis = hubconfig.HistoryBasis
	o.HistoryOptions = engine.HistoryOptions{Guard: guard, FactorSource: h.FactorSource}
	return o, nil
}

func validMemberID(id string) bool {
	n, err := strconv.ParseUint(id, 10, 64)
	return err == nil && n > 0 && strconv.FormatUint(n, 10) == id
}
