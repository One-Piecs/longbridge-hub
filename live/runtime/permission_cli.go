package runtime

import (
	"encoding/json"
	"io"
	"net/http"
	"time"
)

// Explicit local diagnostic; uses config token without putting it on argv.
// Exit 2 means no usable profile, not denied market entitlement.
func managedPermissions(path string,out io.Writer)int{
	v,e:=loadManagedConfig(path)
	if e!=nil||!statusToken.MatchString(v["LB_HUB_TOKEN"]){return 1}
	t:=&http.Transport{Proxy:nil}
	defer t.CloseIdleConnections()
	c:=&http.Client{Transport:t,Timeout:3*time.Second,CheckRedirect:func(*http.Request,[]*http.Request)error{return http.ErrUseLastResponse}}
	return readLocalPermissions(c,"http://127.0.0.1:44131",v["LB_HUB_TOKEN"],out)
}
func readLocalPermissions(c *http.Client,base,token string,out io.Writer)int{
	req,e:=http.NewRequest("GET",base+"/health?permissions=1",nil)
	if e!=nil{return 1}
	req.Header.Set("Authorization","Bearer "+token)
	r,e:=c.Do(req)
	if e!=nil{return 1};defer r.Body.Close()
	if r.StatusCode!=200{return 1}
	b,e:=io.ReadAll(io.LimitReader(r.Body,262145))
	if e!=nil||len(b)>262144{return 1}
	var v struct{
		Status string `json:"status"`
		Permissions permissionHealth `json:"permissions"`
	}
	if json.Unmarshal(b,&v)!=nil{return 1}
	p:=v.Permissions
	if p.MarketDataVerified||p.ProviderRequestPerformed||p.Packages==nil||p.Markets==nil{return 1}
	switch p.State{
	case "auth_required":
		if v.Status!="auth_required"||p.Source!="none"{return 1}
	case "unknown","profile_reported":
		if v.Status!="running"{return 1}
		if p.Source!="none"&&p.Source!="sdk_startup_profile"&&p.Source!="sdk_raw_profile"{return 1}
		if p.State=="profile_reported"{
			if p.Source=="none"{return 1}
			if _,e:=time.Parse(time.RFC3339Nano,p.ObservedAt);e!=nil{return 1}
		}
	default:return 1
	}
	if json.NewEncoder(out).Encode(v)!=nil{return 1}
	if p.State=="profile_reported"{return 0};return 2
}
