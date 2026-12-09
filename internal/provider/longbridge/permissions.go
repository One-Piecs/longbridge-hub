package longbridge

import (
	"context"
	"github.com/One-Piecs/longbridge-hub/v3/internal/entitlement"
	"github.com/longbridge/openapi-go/quote"
	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
	"sort"
	"strings"
	"time"
)

func StartupPermissions(p *quote.UserProfile, now time.Time) entitlement.Snapshot {
	v := entitlement.Unknown("unknown")
	if p == nil {
		return v
	}
	v.Source = "sdk_startup_profile"
	v.ObservedAt = now.UTC().Format(time.RFC3339Nano)
	v.QuoteLevel = p.QuoteLevel
	// Preserve zero values from the SDK; they do not prove denied access.
	sub, hist := p.SubscribeLimit, p.HistoryCandlestickLimit
	v.SubscribeLimit = &sub
	v.HistoryCandlestickLimit = &hist
	if d := p.QuoteLevelDetail; d != nil {
		for k, pkg := range d.ByPackageKey {
			if pkg == nil || k == "" {
				continue
			}
			v.Packages = append(v.Packages, entitlement.Package{Key: k})
		}
		for k, m := range d.ByMarketCode {
			if m == nil || k == "" {
				continue
			}
			v.Markets = append(v.Markets, entitlement.Market{Key: k})
		}
	}
	sort.Slice(v.Packages, func(i, j int) bool { return v.Packages[i].Key < v.Packages[j].Key })
	sort.Slice(v.Markets, func(i, j int) bool { return v.Markets[i].Key < v.Markets[j].Key })
	if v.QuoteLevel != "" || len(v.Packages) > 0 || len(v.Markets) > 0 || sub > 0 || hist > 0 {
		v.State = "profile_reported"
	}
	return v
}

// NewFromCfg has already queried and cached the profile in default WS
// mode. In HTTP mode Profile() may dial WS: do not call it for diagnostics.
// Keep the snapshot immutable; SDK reconnect does not refresh this cache.
func CaptureStartupPermissions(transport string, profile func() *quote.UserProfile, now time.Time) entitlement.Snapshot {
	if transport != "" && !strings.EqualFold(strings.TrimSpace(transport), "ws") {
		return entitlement.Unknown("unknown")
	}
	return StartupPermissions(profile(), now)
}

// The original protobuf is authoritative for package details; no market
// entitlement is inferred from package names, warnings or absent fields.
func RawPermissions(p *quotev1.UserQuoteProfileResponse, now time.Time) entitlement.Snapshot {
	v := entitlement.Unknown("unknown")
	if p == nil {
		return v
	}
	v.Source = "sdk_raw_profile"
	v.RawProfileAvailable = true
	v.ObservedAt = now.UTC().Format(time.RFC3339Nano)
	v.QuoteLevel = p.GetQuoteLevel()
	sub, hist := p.GetSubscribeLimit(), p.GetHistoryCandlestickLimit()
	v.SubscribeLimit = &sub
	v.HistoryCandlestickLimit = &hist
	stamp := func(n int64) string {
		if n <= 0 || n > 253402300799 {
			return ""
		}
		return time.Unix(n, 0).UTC().Format(time.RFC3339)
	}
	convert := func(k string, p *quotev1.UserQuoteLevelDetail_PackageDetail) entitlement.Package {
		if p.GetKey() != "" {
			k = p.GetKey()
		}
		return entitlement.Package{Key: k, Name: p.GetName(), Description: p.GetDescription(), StartAt: stamp(p.GetStart()), EndAt: stamp(p.GetEnd())}
	}
	if d := p.GetQuoteLevelDetail(); d != nil {
		for k, pkg := range d.GetByPackageKey() {
			if pkg == nil {
				continue
			}
			x := convert(k, pkg)
			if x.Key == "" {
				continue
			}
			v.Packages = append(v.Packages, x)
			v.PackageValidityAvailable = v.PackageValidityAvailable || (x.StartAt != "" && x.EndAt != "")
		}
		for k, m := range d.GetByMarketCode() {
			if m == nil || k == "" {
				continue
			}
			x := entitlement.Market{Key: k, Warning: m.GetWarningMsg()}
			for _, pkg := range m.GetPackages() {
				if pkg == nil {
					continue
				}
				item := convert("", pkg)
				if item.Key == "" {
					continue
				}
				x.Packages = append(x.Packages, item)
				v.PackageValidityAvailable = v.PackageValidityAvailable || (item.StartAt != "" && item.EndAt != "")
			}
			sort.Slice(x.Packages, func(i, j int) bool { return x.Packages[i].Key < x.Packages[j].Key })
			v.Markets = append(v.Markets, x)
		}
	}
	for _, rate := range p.GetRateLimit() {
		if rate != nil {
			v.RateLimits = append(v.RateLimits, entitlement.Rate{Command: uint32(rate.GetCommand()), Limit: rate.GetLimit(), Burst: rate.GetBurst()})
		}
	}
	sort.Slice(v.Packages, func(i, j int) bool { return v.Packages[i].Key < v.Packages[j].Key })
	sort.Slice(v.Markets, func(i, j int) bool { return v.Markets[i].Key < v.Markets[j].Key })
	sort.Slice(v.RateLimits, func(i, j int) bool { return v.RateLimits[i].Command < v.RateLimits[j].Command })
	if v.QuoteLevel != "" || len(v.Packages) > 0 || len(v.Markets) > 0 || len(v.RateLimits) > 0 || sub > 0 || hist > 0 {
		v.State = "profile_reported"
	}
	return v
}

// Optional adapter implemented by the isolated SDK patch candidate.
// Stock SDK builds intentionally expose no refresh capability.
type RawProfileSDK interface {
	RawQuoteProfile() *quotev1.UserQuoteProfileResponse
	RefreshQuoteProfile(context.Context) (*quotev1.UserQuoteProfileResponse, error)
}

func NewPermissionService(transport string, q *quote.QuoteContext, now time.Time) *entitlement.Service {
	p := CaptureStartupPermissions(transport, q.Profile, now)
	if transport != "" && !strings.EqualFold(strings.TrimSpace(transport), "ws") {
		return entitlement.New(p, nil)
	}
	if raw, ok := any(q).(RawProfileSDK); ok {
		if v := raw.RawQuoteProfile(); v != nil {
			p = RawPermissions(v, now)
		}
		p.RefreshSupported = true
		return entitlement.New(p, func(ctx context.Context) (entitlement.Snapshot, error) {
			v, e := raw.RefreshQuoteProfile(ctx)
			if e != nil {
				return entitlement.Snapshot{}, e
			}
			return RawPermissions(v, time.Now()), nil
		})
	}
	return entitlement.New(p, nil)
}
