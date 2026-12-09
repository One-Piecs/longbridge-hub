package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"crypto/tls"
	"strings"
	"testing"
	"time"

	"github.com/longbridge/openapi-go/quote"
)

func TestPermissionProfileSnapshot(t *testing.T){
	at:=time.Date(2026,12,9,0,0,0,0,time.UTC)
	p:=&quote.UserProfile{MemberId:987654321,QuoteLevel:"fixture-level",SubscribeLimit:100,HistoryCandlestickLimit:200,
		QuoteLevelDetail:&quote.UserQuoteLevelDetail{
			ByPackageKey:map[string]*quote.PackageDetail{"z":{Limit:3,Burst:4},"a":{Limit:1,Burst:2},"nil":nil},
			ByMarketCode:map[string]*quote.MarketPackageDetail{"US":{Limit:5,Burst:6},"HK":{Limit:7,Burst:8}},
		}}
	calls:=0
	v:=captureStartupPermissions("ws",func()*quote.UserProfile{calls++;return p},at)
	if calls!=1||v.State!="profile_reported"||v.Source!="sdk_startup_profile"||v.ObservedAt!=at.Format(time.RFC3339Nano)||v.QuoteLevel!="fixture-level"||*v.SubscribeLimit!=100||*v.HistoryCandlestickLimit!=200||len(v.Packages)!=2||v.Packages[0].Key!="a"||v.Markets[0].Key!="HK"{t.Fatal(v)}
	if v.MarketDataVerified||v.ProviderRequestPerformed||v.PackageValidityAvailable{t.Fatal("false verification claim")}
	p.SubscribeLimit=999;p.QuoteLevelDetail.ByPackageKey["a"].Limit=999
	if *v.SubscribeLimit!=100||v.Packages[0].Limit!=1{t.Fatal("snapshot mutated")}
	raw,e:=json.Marshal(v);if e!=nil||strings.Contains(string(raw),"987654321"){t.Fatal("member ID exposed")}
	for _,transport:=range []string{"http","invalid"}{
		x:=captureStartupPermissions(transport,func()*quote.UserProfile{calls++;return p},at)
		if x.State!="unknown"||x.Source!="none"||calls!=1{t.Fatal("diagnostic opened a transport",x)}
	}
	if v:=startupPermissions(&quote.UserProfile{},at);v.State!="unknown"||v.Source!="sdk_startup_profile"{t.Fatal("empty profile asserted permissions",v)}
	if v:=startupPermissions(nil,at);v.State!="unknown"||v.SubscribeLimit!=nil{t.Fatal(v)}
}

func TestPermissionHealthContract(t *testing.T){
	token:="fixture-private-token-123"
	base:=authRequiredHandler(token)
	h:=withPermissionHealth(base,token,"auth_required",unknownPermissions("auth_required"))
	for _,tc:=range []struct{method,path,auth string;code int;body string}{
		{"GET","/health","",200,"{\"status\":\"auth_required\"}\n"},
		{"GET","/health?permissions=1","",401,""},
		{"GET","/health?permissions=1","wrong",401,""},
		{"POST","/health?permissions=1",token,405,""},
		{"GET","/health?permissions=0",token,400,""},
		{"GET","/health?permissions=1&permissions=1",token,400,""},
		{"GET","/health?permissions=1",token,200,""},
	}{
		req:=httptest.NewRequest(tc.method,tc.path,nil)
		if tc.auth!=""{req.Header.Set("Authorization","Bearer "+tc.auth)}
		w:=httptest.NewRecorder();h.ServeHTTP(w,req)
		if w.Code!=tc.code||(tc.body!=""&&w.Body.String()!=tc.body)||strings.Contains(w.Body.String(),token){t.Fatal(tc,w.Code,w.Body.String())}
		if tc.code==200&&strings.Contains(tc.path,"?"){
			var v struct{Status string;Permissions permissionHealth}
			if json.Unmarshal(w.Body.Bytes(),&v)!=nil||v.Status!="auth_required"||v.Permissions.State!="auth_required"||v.Permissions.ProviderRequestPerformed||v.Permissions.MarketDataVerified||v.Permissions.Packages==nil{t.Fatal(w.Body.String())}
		}
	}
	// Normal local status stays unchanged, and LAN readers cannot obtain
	// account permission diagnostics via the shared token translation.
	active:=withPermissionHealth(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){w.Write([]byte("{\"status\":\"running\"}\n"))}),token,"running",startupPermissions(&quote.UserProfile{QuoteLevel:"fixture-level"},time.Now()))
	req:=httptest.NewRequest("GET","/health?permissions=1",nil);req.Header.Set("Authorization","Bearer "+token)
	w:=httptest.NewRecorder();active.ServeHTTP(w,req)
	if w.Code!=200||!strings.Contains(w.Body.String(),"fixture-level"){t.Fatal(w.Body.String())}
	req.Header.Add("Authorization","Bearer "+token)
	w=httptest.NewRecorder();active.ServeHTTP(w,req);if w.Code!=401{t.Fatal("duplicate auth accepted")}
	lan:=(&lanConfig{token:strings.Repeat("r",32),allowed:netip.MustParsePrefix("192.168.4.0/24")}).handler(active,token)
	req=httptest.NewRequest("GET","/health?permissions=1",nil)
	req.RemoteAddr="192.168.4.3:1234";req.TLS=&tls.ConnectionState{};req.Header.Set("Authorization","Bearer "+strings.Repeat("r",32))
	w=httptest.NewRecorder();lan.ServeHTTP(w,req);if w.Code!=403||strings.Contains(w.Body.String(),"fixture-level"){t.Fatal("LAN diagnostic exposed")}
}
