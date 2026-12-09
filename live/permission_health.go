package main

import (
	"crypto/subtle"
	"encoding/json"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/longbridge/openapi-go/quote"
)

// This is provider-reported startup metadata, not a permission probe for
// any particular symbol or a statement about current transport readiness.
// SDK v0.33.0 does not expose package name, description or validity dates.
type permissionLimit struct {
	Key string `json:"key"`
	Limit int32 `json:"limit"`
	Burst int32 `json:"burst"`
}
type permissionHealth struct {
	State string `json:"state"`
	Source string `json:"source"`
	ObservedAt string `json:"observed_at,omitempty"`
	QuoteLevel string `json:"quote_level,omitempty"`
	SubscribeLimit *int32 `json:"subscribe_limit,omitempty"`
	HistoryCandlestickLimit *int32 `json:"history_candlestick_limit,omitempty"`
	Packages []permissionLimit `json:"packages"`
	Markets []permissionLimit `json:"markets"`
	PackageValidityAvailable bool `json:"package_validity_available"`
	MarketDataVerified bool `json:"market_data_verified"`
	ProviderRequestPerformed bool `json:"provider_request_performed"`
}
func unknownPermissions(state string) permissionHealth {
	return permissionHealth{State:state,Source:"none",Packages:[]permissionLimit{},Markets:[]permissionLimit{}}
}
func startupPermissions(p *quote.UserProfile, now time.Time) permissionHealth {
	v:=unknownPermissions("unknown")
	if p==nil{return v}
	v.Source="sdk_startup_profile"
	v.ObservedAt=now.UTC().Format(time.RFC3339Nano)
	v.QuoteLevel=p.QuoteLevel
	// Preserve zero values from the SDK; they do not prove denied access.
	sub,hist:=p.SubscribeLimit,p.HistoryCandlestickLimit
	v.SubscribeLimit=&sub
	v.HistoryCandlestickLimit=&hist
	if d:=p.QuoteLevelDetail;d!=nil{
		for k,pkg:=range d.ByPackageKey{
			if pkg==nil||k==""{continue}
			v.Packages=append(v.Packages,permissionLimit{Key:k,Limit:pkg.Limit,Burst:pkg.Burst})
		}
		for k,m:=range d.ByMarketCode{
			if m==nil||k==""{continue}
			v.Markets=append(v.Markets,permissionLimit{Key:k,Limit:m.Limit,Burst:m.Burst})
		}
	}
	sort.Slice(v.Packages,func(i,j int)bool{return v.Packages[i].Key<v.Packages[j].Key})
	sort.Slice(v.Markets,func(i,j int)bool{return v.Markets[i].Key<v.Markets[j].Key})
	if v.QuoteLevel!=""||len(v.Packages)>0||len(v.Markets)>0||sub>0||hist>0{
		v.State="profile_reported"
	}
	return v
}

// NewFromCfg has already queried and cached the profile in default WS
// mode. In HTTP mode Profile() may dial WS: do not call it for diagnostics.
// Keep the snapshot immutable; SDK reconnect does not refresh this cache.
func captureStartupPermissions(transport string, profile func()*quote.UserProfile, now time.Time) permissionHealth {
	if transport!=""&&!strings.EqualFold(strings.TrimSpace(transport),"ws"){
		return unknownPermissions("unknown")
	}
	return startupPermissions(profile(),now)
}

// Bare /health retains the exact liveness wire contract. Detailed health
// is an explicit authenticated local read; no SDK, provider or DB calls.
func withPermissionHealth(next http.Handler,token,status string,p permissionHealth)http.Handler{
	return http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){
		if r.URL.Path!="/health"||r.URL.RawQuery==""{
			next.ServeHTTP(w,r);return
		}
		w.Header().Set("Cache-Control","no-store")
		w.Header().Set("Content-Type","application/json")
		write:=func(code int,v any){w.WriteHeader(code);_ = json.NewEncoder(w).Encode(v)}
		if r.Method!="GET"{w.Header().Set("Allow","GET");write(405,map[string]string{"error":"method_not_allowed"});return}
		auth:=r.Header.Values("Authorization")
		if len(token)<16||len(auth)!=1||subtle.ConstantTimeCompare([]byte(auth[0]),[]byte("Bearer "+token))!=1{
			write(401,map[string]string{"error":"unauthorized"});return
		}
		if r.URL.RawQuery!="permissions=1"||r.URL.RawPath!=""{
			write(400,map[string]string{"error":"invalid_request"});return
		}
		write(200,struct{
			Status string `json:"status"`
			Permissions permissionHealth `json:"permissions"`
		}{status,p})
	})
}
