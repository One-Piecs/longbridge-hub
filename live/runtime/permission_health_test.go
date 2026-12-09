package runtime

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"github.com/One-Piecs/longbridge-hub/v3/internal/entitlement"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/longbridge/openapi-go/quote"
	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
)

func TestPermissionProfileSnapshot(t *testing.T) {
	at := time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC)
	p := &quote.UserProfile{MemberId: 987654321, QuoteLevel: "fixture-level", SubscribeLimit: 100, HistoryCandlestickLimit: 200,
		QuoteLevelDetail: &quote.UserQuoteLevelDetail{
			ByPackageKey: map[string]*quote.PackageDetail{"z": {Limit: 3, Burst: 4}, "a": {Limit: 1, Burst: 2}, "nil": nil},
			ByMarketCode: map[string]*quote.MarketPackageDetail{"US": {Limit: 5, Burst: 6}, "HK": {Limit: 7, Burst: 8}},
		}}
	calls := 0
	v := captureStartupPermissions("ws", func() *quote.UserProfile { calls++; return p }, at)
	if calls != 1 || v.State != "profile_reported" || v.Source != "sdk_startup_profile" || v.ObservedAt != at.Format(time.RFC3339Nano) || v.QuoteLevel != "fixture-level" || *v.SubscribeLimit != 100 || *v.HistoryCandlestickLimit != 200 || len(v.Packages) != 2 || v.Packages[0].Key != "a" || v.Markets[0].Key != "HK" {
		t.Fatal(v)
	}
	if v.MarketDataVerified || v.ProviderRequestPerformed || v.PackageValidityAvailable {
		t.Fatal("false verification claim")
	}
	p.SubscribeLimit = 999
	delete(p.QuoteLevelDetail.ByPackageKey, "a")
	if *v.SubscribeLimit != 100 || v.Packages[0].Key != "a" {
		t.Fatal("snapshot mutated")
	}
	raw, e := json.Marshal(v)
	if e != nil || strings.Contains(string(raw), "987654321") {
		t.Fatal("member ID exposed")
	}
	for _, transport := range []string{"http", "invalid"} {
		x := captureStartupPermissions(transport, func() *quote.UserProfile { calls++; return p }, at)
		if x.State != "unknown" || x.Source != "none" || calls != 1 {
			t.Fatal("diagnostic opened a transport", x)
		}
	}
	if v := startupPermissions(&quote.UserProfile{}, at); v.State != "unknown" || v.Source != "sdk_startup_profile" {
		t.Fatal("empty profile asserted permissions", v)
	}
	if v := startupPermissions(nil, at); v.State != "unknown" || v.SubscribeLimit != nil {
		t.Fatal(v)
	}
}

func TestPermissionHealthContract(t *testing.T) {
	token := "fixture-private-token-123"
	base := authRequiredHandler(token)
	h := withPermissionHealth(base, token, "auth_required", unknownPermissions("auth_required"))
	for _, tc := range []struct {
		method, path, auth string
		code               int
		body               string
	}{
		{"GET", "/health", "", 200, "{\"status\":\"auth_required\"}\n"},
		{"GET", "/health?permissions=1", "", 401, ""},
		{"GET", "/health?permissions=1", "wrong", 401, ""},
		{"POST", "/health?permissions=1", token, 405, ""},
		{"GET", "/health?permissions=0", token, 400, ""},
		{"GET", "/health?permissions=1&permissions=1", token, 400, ""},
		{"GET", "/health?permissions=1", token, 200, ""},
	} {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		if tc.auth != "" {
			req.Header.Set("Authorization", "Bearer "+tc.auth)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != tc.code || (tc.body != "" && w.Body.String() != tc.body) || strings.Contains(w.Body.String(), token) {
			t.Fatal(tc, w.Code, w.Body.String())
		}
		if tc.code == 200 && strings.Contains(tc.path, "?") {
			var v struct {
				Status      string
				Permissions permissionHealth
			}
			if json.Unmarshal(w.Body.Bytes(), &v) != nil || v.Status != "auth_required" || v.Permissions.State != "auth_required" || v.Permissions.ProviderRequestPerformed || v.Permissions.MarketDataVerified || v.Permissions.Packages == nil {
				t.Fatal(w.Body.String())
			}
		}
	}
	// Normal local status stays unchanged, and LAN readers cannot obtain
	// account permission diagnostics via the shared token translation.
	active := withPermissionHealth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("{\"status\":\"running\"}\n")) }), token, "running", startupPermissions(&quote.UserProfile{QuoteLevel: "fixture-level"}, time.Now()))
	req := httptest.NewRequest("GET", "/health?permissions=1", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	active.ServeHTTP(w, req)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "fixture-level") {
		t.Fatal(w.Body.String())
	}
	req.Header.Add("Authorization", "Bearer "+token)
	w = httptest.NewRecorder()
	active.ServeHTTP(w, req)
	if w.Code != 401 {
		t.Fatal("duplicate auth accepted")
	}
	lan := (&lanConfig{token: strings.Repeat("r", 32), allowed: netip.MustParsePrefix("192.168.4.0/24")}).handler(active, token)
	req = httptest.NewRequest("GET", "/health?permissions=1", nil)
	req.RemoteAddr = "192.168.4.3:1234"
	req.TLS = &tls.ConnectionState{}
	req.Header.Set("Authorization", "Bearer "+strings.Repeat("r", 32))
	w = httptest.NewRecorder()
	lan.ServeHTTP(w, req)
	if w.Code != 403 || strings.Contains(w.Body.String(), "fixture-level") {
		t.Fatal("LAN diagnostic exposed")
	}
}

func fixtureRawProfile() *quotev1.UserQuoteProfileResponse {
	return &quotev1.UserQuoteProfileResponse{
		MemberId: 987654321, QuoteLevel: "fixture", SubscribeLimit: 500, HistoryCandlestickLimit: 200,
		RateLimit: []*quotev1.RateLimit{{Command: quotev1.Command_QuerySecurityQuote, Limit: 10, Burst: 20}},
		QuoteLevelDetail: &quotev1.UserQuoteLevelDetail{
			ByPackageKey: map[string]*quotev1.UserQuoteLevelDetail_PackageDetail{
				"z": {Key: "z", Name: "Fixture Z", Description: "fixture description", Start: 1796000000, End: 1799000000},
				"a": {Key: "a", Name: "Fixture A"},
			},
			ByMarketCode: map[string]*quotev1.UserQuoteLevelDetail_MarketPackageDetail{
				"US": {Packages: []*quotev1.UserQuoteLevelDetail_PackageDetail{{Key: "z", Start: 1796000000, End: 1799000000}}},
				"HK": {WarningMsg: "fixture provider warning"},
			},
		},
	}
}
func TestRawPermissionProfile(t *testing.T) {
	now := time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC)
	p := fixtureRawProfile()
	v := rawPermissions(p, now)
	if !v.RawProfileAvailable || !v.PackageValidityAvailable || v.State != "profile_reported" || v.Packages[0].Key != "a" || v.Packages[1].Name != "Fixture Z" || v.Packages[1].Description != "fixture description" || v.Packages[1].StartAt != time.Unix(1796000000, 0).UTC().Format(time.RFC3339) || v.Packages[1].EndAt != time.Unix(1799000000, 0).UTC().Format(time.RFC3339) {
		t.Fatal(v)
	}
	if v.Markets[0].Key != "HK" || v.Markets[0].Warning != "fixture provider warning" || len(v.Markets[1].Packages) != 1 || len(v.RateLimits) != 1 || v.RateLimits[0].Limit != 10 || v.RateLimits[0].Burst != 20 {
		t.Fatal(v)
	}
	p.QuoteLevelDetail.ByPackageKey["z"].Name = "changed"
	if v.Packages[1].Name != "Fixture Z" {
		t.Fatal("snapshot changed")
	}
	b, e := json.Marshal(v)
	if e != nil || strings.Contains(string(b), "987654321") || v.MarketDataVerified || v.ProviderRequestPerformed {
		t.Fatal("unsafe profile response", e)
	}
	if v := rawPermissions(nil, now); v.RawProfileAvailable || v.State != "unknown" {
		t.Fatal(v)
	}
}
func TestPermissionRefreshBudget(t *testing.T) {
	now := time.Now()
	calls := 0
	fail := false
	s := entitlement.New(unknownPermissions("unknown"), func(ctx context.Context) (entitlement.Snapshot, error) {
		calls++
		if _, ok := ctx.Deadline(); !ok {
			t.Error("no deadline")
		}
		if fail {
			return entitlement.Snapshot{}, errors.New("fixture secret")
		}
		return rawPermissions(fixtureRawProfile(), time.Now()), nil
	})
	v, e := s.Refresh(context.Background(), now)
	if e != nil || !v.ProviderRequestPerformed || !v.RefreshSupported || calls != 1 || s.Read().ProviderRequestPerformed {
		t.Fatal(e, v, calls)
	}
	if _, e = s.Refresh(context.Background(), now.Add(59*time.Second)); !errors.Is(e, entitlement.ErrRateLimited) || calls != 1 {
		t.Fatal(e, calls)
	}
	fail = true
	if _, e = s.Refresh(context.Background(), now.Add(time.Minute)); !errors.Is(e, entitlement.ErrRefreshFailed) || calls != 2 || s.Read().QuoteLevel != "fixture" {
		t.Fatal(e, calls)
	}
	if _, e = s.Refresh(context.Background(), now.Add(61*time.Second)); !errors.Is(e, entitlement.ErrRateLimited) || calls != 2 {
		t.Fatal("failure retry admitted", e, calls)
	}
}
func TestPermissionRefreshHTTP(t *testing.T) {
	token := "fixture-private-token-123"
	s := entitlement.New(unknownPermissions("unknown"), nil)
	h := withPermissionService(authRequiredHandler(token), token, "running", s)
	for _, tc := range []struct {
		method, path, auth, body string
		code                     int
	}{
		{"GET", "/v3/permissions/refresh", token, "", 405},
		{"POST", "/v3/permissions/refresh", "", "", 401},
		{"POST", "/v3/permissions/refresh?x=1", token, "", 400},
		{"POST", "/v3/permissions/refresh", token, "{}", 400},
		{"POST", "/v3/permissions/refresh", token, "", 501},
	} {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		if tc.auth != "" {
			req.Header.Set("Authorization", "Bearer "+tc.auth)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != tc.code || strings.Contains(w.Body.String(), token) {
			t.Fatal(tc, w.Code, w.Body.String())
		}
	}
	calls := 0
	s = entitlement.New(unknownPermissions("unknown"), func(context.Context) (entitlement.Snapshot, error) {
		calls++
		return rawPermissions(fixtureRawProfile(), time.Now()), nil
	})
	h = withPermissionService(authRequiredHandler(token), token, "running", s)
	req := httptest.NewRequest("GET", "/health?permissions=1", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != 200 || calls != 0 {
		t.Fatal("GET performed provider request")
	}
	req = httptest.NewRequest("POST", "/v3/permissions/refresh", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != 200 || calls != 1 || !strings.Contains(w.Body.String(), "\"provider_request_performed\":true") {
		t.Fatal(w.Code, w.Body.String(), calls)
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != 429 || calls != 1 {
		t.Fatal("refresh not limited")
	}
}
