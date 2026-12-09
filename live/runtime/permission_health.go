package runtime

import (
	"crypto/subtle"
	"encoding/json"
	"net/http"
	"sort"
	"strings"
	"sync"
	"context"
	"time"

	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"

	"github.com/longbridge/openapi-go/quote"
)

// This is provider-reported startup metadata, not a permission probe for
// any particular symbol or a statement about current transport readiness.
// SDK v0.33.0 does not expose package name, description or validity dates.
type permissionPackage struct {
	Key string `json:"key"`
	Name string `json:"name,omitempty"`
	Description string `json:"description,omitempty"`
	StartAt string `json:"start_at,omitempty"`
	EndAt string `json:"end_at,omitempty"`
}
type permissionMarket struct {
	Key string `json:"key"`
	Packages []permissionPackage `json:"packages,omitempty"`
	Warning string `json:"warning,omitempty"`
}
type permissionRate struct {
	Command uint32 `json:"command"`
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
	Packages []permissionPackage `json:"packages"`
	Markets []permissionMarket `json:"markets"`
	RateLimits []permissionRate `json:"rate_limits,omitempty"`
	RawProfileAvailable bool `json:"raw_profile_available"`
	RefreshSupported bool `json:"refresh_supported"`
	PackageValidityAvailable bool `json:"package_validity_available"`
	MarketDataVerified bool `json:"market_data_verified"`
	ProviderRequestPerformed bool `json:"provider_request_performed"`
}
func unknownPermissions(state string) permissionHealth {
	return permissionHealth{State:state,Source:"none",Packages:[]permissionPackage{},Markets:[]permissionMarket{}}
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
			v.Packages=append(v.Packages,permissionPackage{Key:k})
		}
		for k,m:=range d.ByMarketCode{
			if m==nil||k==""{continue}
			v.Markets=append(v.Markets,permissionMarket{Key:k})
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
	return withPermissionService(next,token,status,&permissionService{snapshot:p})
}

func withPermissionService(next http.Handler,token,status string,s *permissionService)http.Handler{
	return http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){
		refresh:=r.URL.Path=="/v3/permissions/refresh"
		if !refresh&&(r.URL.Path!="/health"||r.URL.RawQuery==""){
			next.ServeHTTP(w,r);return
		}
		w.Header().Set("Cache-Control","no-store")
		w.Header().Set("Content-Type","application/json")
		write:=func(code int,v any){w.WriteHeader(code);_ = json.NewEncoder(w).Encode(v)}
		method:="GET";if refresh{method="POST"}
		if r.Method!=method{w.Header().Set("Allow",method);write(405,map[string]string{"error":"method_not_allowed"});return}
		auth:=r.Header.Values("Authorization")
		if len(token)<16||len(auth)!=1||subtle.ConstantTimeCompare([]byte(auth[0]),[]byte("Bearer "+token))!=1{
			write(401,map[string]string{"error":"unauthorized"});return
		}
		if r.URL.RawPath!=""||(!refresh&&r.URL.RawQuery!="permissions=1")||(refresh&&(r.URL.RawQuery!=""||r.ContentLength!=0||len(r.TransferEncoding)!=0)){
			write(400,map[string]string{"error":"invalid_request"});return
		}
		p:=s.read()
		if refresh{
			var code int
			p,code=s.refresh(r.Context(),time.Now())
			if code!=200{write(code,map[string]string{"error":map[int]string{501:"refresh_unavailable",429:"refresh_rate_limited",502:"profile_refresh_failed"}[code]});return}
		}
		write(200,struct{
			Status string `json:"status"`
			Permissions permissionHealth `json:"permissions"`
		}{status,p})
	})
}


// The original protobuf is authoritative for package details; no market
// entitlement is inferred from package names, warnings or absent fields.
func rawPermissions(p *quotev1.UserQuoteProfileResponse,now time.Time) permissionHealth {
	v:=unknownPermissions("unknown")
	if p==nil{return v}
	v.Source="sdk_raw_profile";v.RawProfileAvailable=true
	v.ObservedAt=now.UTC().Format(time.RFC3339Nano)
	v.QuoteLevel=p.GetQuoteLevel()
	sub,hist:=p.GetSubscribeLimit(),p.GetHistoryCandlestickLimit()
	v.SubscribeLimit=&sub;v.HistoryCandlestickLimit=&hist
	stamp:=func(n int64)string{if n<=0||n>253402300799{return ""};return time.Unix(n,0).UTC().Format(time.RFC3339)}
	convert:=func(k string,p *quotev1.UserQuoteLevelDetail_PackageDetail)permissionPackage{
		if p.GetKey()!=""{k=p.GetKey()}
		return permissionPackage{Key:k,Name:p.GetName(),Description:p.GetDescription(),StartAt:stamp(p.GetStart()),EndAt:stamp(p.GetEnd())}
	}
	if d:=p.GetQuoteLevelDetail();d!=nil{
		for k,pkg:=range d.GetByPackageKey(){
			if pkg==nil{continue}
			x:=convert(k,pkg)
			if x.Key==""{continue}
			v.Packages=append(v.Packages,x)
			v.PackageValidityAvailable=v.PackageValidityAvailable||(x.StartAt!=""&&x.EndAt!="")
		}
		for k,m:=range d.GetByMarketCode(){
			if m==nil||k==""{continue}
			x:=permissionMarket{Key:k,Warning:m.GetWarningMsg()}
			for _,pkg:=range m.GetPackages(){
				if pkg==nil{continue}
				item:=convert("",pkg);if item.Key==""{continue}
				x.Packages=append(x.Packages,item)
				v.PackageValidityAvailable=v.PackageValidityAvailable||(item.StartAt!=""&&item.EndAt!="")
			}
			sort.Slice(x.Packages,func(i,j int)bool{return x.Packages[i].Key<x.Packages[j].Key})
			v.Markets=append(v.Markets,x)
		}
	}
	for _,rate:=range p.GetRateLimit(){
		if rate!=nil{v.RateLimits=append(v.RateLimits,permissionRate{Command:uint32(rate.GetCommand()),Limit:rate.GetLimit(),Burst:rate.GetBurst()})}
	}
	sort.Slice(v.Packages,func(i,j int)bool{return v.Packages[i].Key<v.Packages[j].Key})
	sort.Slice(v.Markets,func(i,j int)bool{return v.Markets[i].Key<v.Markets[j].Key})
	sort.Slice(v.RateLimits,func(i,j int)bool{return v.RateLimits[i].Command<v.RateLimits[j].Command})
	if v.QuoteLevel!=""||len(v.Packages)>0||len(v.Markets)>0||len(v.RateLimits)>0||sub>0||hist>0{v.State="profile_reported"}
	return v
}

// Optional adapter implemented by the isolated SDK patch candidate.
// Stock SDK builds intentionally expose no refresh capability.
type rawProfileSDK interface{
	RawQuoteProfile() *quotev1.UserQuoteProfileResponse
	RefreshQuoteProfile(context.Context)(*quotev1.UserQuoteProfileResponse,error)
}
type permissionService struct{
	mu sync.Mutex
	snapshot permissionHealth
	fetch func(context.Context)(*quotev1.UserQuoteProfileResponse,error)
	lastAttempt time.Time
	inFlight bool
}
func newPermissionService(transport string,q *quote.QuoteContext,now time.Time)*permissionService{
	s:=&permissionService{snapshot:captureStartupPermissions(transport,q.Profile,now)}
	if transport!=""&&!strings.EqualFold(strings.TrimSpace(transport),"ws"){return s}
	if raw,ok:=any(q).(rawProfileSDK);ok{
		if p:=raw.RawQuoteProfile();p!=nil{s.snapshot=rawPermissions(p,now)}
		s.fetch=raw.RefreshQuoteProfile
		s.snapshot.RefreshSupported=true
	}
	return s
}
func(s *permissionService) read()permissionHealth{
	s.mu.Lock();defer s.mu.Unlock()
	v:=s.snapshot;v.ProviderRequestPerformed=false
	return v
}
func(s *permissionService) refresh(parent context.Context,now time.Time)(permissionHealth,int){
	s.mu.Lock()
	if s.fetch==nil{s.mu.Unlock();return permissionHealth{},501}
	if s.inFlight||(!s.lastAttempt.IsZero()&&now.Sub(s.lastAttempt)<time.Minute){s.mu.Unlock();return permissionHealth{},429}
	s.inFlight=true;s.lastAttempt=now;s.mu.Unlock()
	ctx,cancel:=context.WithTimeout(parent,10*time.Second);defer cancel()
	p,e:=s.fetch(ctx)
	s.mu.Lock();defer s.mu.Unlock();s.inFlight=false
	if e!=nil||p==nil||ctx.Err()!=nil{return permissionHealth{},502}
	v:=rawPermissions(p,time.Now())
	if v.State!="profile_reported"{return permissionHealth{},502}
	v.RefreshSupported=true
	s.snapshot=v
	v.ProviderRequestPerformed=true
	return v,200
}
