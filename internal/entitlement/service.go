// Package entitlement owns detached permission snapshots and refresh admission.
// It does not perform networking, SDK mapping, or HTTP status encoding.
package entitlement

import (
	"context"
	"errors"
	"sync"
	"time"
)

// This is provider-reported startup metadata, not a permission probe for
// any particular symbol or a statement about current transport readiness.
// SDK v0.33.0 does not expose package name, description or validity dates.
type Package struct {
	Key         string `json:"key"`
	Name        string `json:"name,omitempty"`
	Description string `json:"description,omitempty"`
	StartAt     string `json:"start_at,omitempty"`
	EndAt       string `json:"end_at,omitempty"`
}
type Market struct {
	Key      string    `json:"key"`
	Packages []Package `json:"packages,omitempty"`
	Warning  string    `json:"warning,omitempty"`
}
type Rate struct {
	Command uint32 `json:"command"`
	Limit   int32  `json:"limit"`
	Burst   int32  `json:"burst"`
}
type Snapshot struct {
	State                    string    `json:"state"`
	Source                   string    `json:"source"`
	ObservedAt               string    `json:"observed_at,omitempty"`
	QuoteLevel               string    `json:"quote_level,omitempty"`
	SubscribeLimit           *int32    `json:"subscribe_limit,omitempty"`
	HistoryCandlestickLimit  *int32    `json:"history_candlestick_limit,omitempty"`
	Packages                 []Package `json:"packages"`
	Markets                  []Market  `json:"markets"`
	RateLimits               []Rate    `json:"rate_limits,omitempty"`
	RawProfileAvailable      bool      `json:"raw_profile_available"`
	RefreshSupported         bool      `json:"refresh_supported"`
	PackageValidityAvailable bool      `json:"package_validity_available"`
	MarketDataVerified       bool      `json:"market_data_verified"`
	ProviderRequestPerformed bool      `json:"provider_request_performed"`
}

func Unknown(state string) Snapshot {
	return Snapshot{State: state, Source: "none", Packages: []Package{}, Markets: []Market{}}
}

var (
	ErrUnavailable   = errors.New("permission refresh unavailable")
	ErrRateLimited   = errors.New("permission refresh rate limited")
	ErrRefreshFailed = errors.New("permission refresh failed")
)

type Service struct {
	mu          sync.Mutex
	snapshot    Snapshot
	fetch       func(context.Context) (Snapshot, error)
	lastAttempt time.Time
	inFlight    bool
}

func New(s Snapshot, fetch func(context.Context) (Snapshot, error)) *Service {
	return &Service{snapshot: clone(s), fetch: fetch}
}

// Copy every mutable field before handing a snapshot to another consumer.
func clone(s Snapshot) Snapshot {
	if s.SubscribeLimit != nil {
		v := *s.SubscribeLimit
		s.SubscribeLimit = &v
	}
	if s.HistoryCandlestickLimit != nil {
		v := *s.HistoryCandlestickLimit
		s.HistoryCandlestickLimit = &v
	}
	if s.Packages != nil {
		s.Packages = append([]Package{}, s.Packages...)
	}
	if s.Markets != nil {
		s.Markets = append([]Market{}, s.Markets...)
	}
	for i := range s.Markets {
		if s.Markets[i].Packages != nil {
			s.Markets[i].Packages = append([]Package{}, s.Markets[i].Packages...)
		}
	}
	if s.RateLimits != nil {
		s.RateLimits = append([]Rate{}, s.RateLimits...)
	}
	return s
}

func (s *Service) Read() Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := clone(s.snapshot)
	v.ProviderRequestPerformed = false
	return v
}

// Admission counts attempts (including failure), not successful responses.
func (s *Service) Refresh(parent context.Context, now time.Time) (Snapshot, error) {
	s.mu.Lock()
	if s.fetch == nil {
		s.mu.Unlock()
		return Snapshot{}, ErrUnavailable
	}
	if s.inFlight || (!s.lastAttempt.IsZero() && now.Sub(s.lastAttempt) < time.Minute) {
		s.mu.Unlock()
		return Snapshot{}, ErrRateLimited
	}
	s.inFlight = true
	s.lastAttempt = now
	s.mu.Unlock()
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	p, e := s.fetch(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.inFlight = false
	if e != nil || ctx.Err() != nil || p.State != "profile_reported" {
		return Snapshot{}, ErrRefreshFailed
	}
	p.RefreshSupported = true
	p.ProviderRequestPerformed = false
	s.snapshot = clone(p)
	v := clone(p)
	v.ProviderRequestPerformed = true
	return v, nil
}
