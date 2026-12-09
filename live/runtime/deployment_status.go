package runtime

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"regexp"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/owner"
)

var statusToken = regexp.MustCompile(`^[A-Za-z0-9._~+/-]{16,256}$`)

// No redirects, proxy, provider calls or server body disclosure.
func managedStatus(path string, out io.Writer) int {
	values, err := loadManagedConfig(path)
	if err != nil || !statusToken.MatchString(values["LB_HUB_TOKEN"]) { return 1 }
	transport := &http.Transport{Proxy:nil}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport:transport,Timeout:3*time.Second,
		CheckRedirect:func(*http.Request,[]*http.Request)error{return http.ErrUseLastResponse}}
	return deploymentStatus(client,"http://127.0.0.1:44131",values["LB_HUB_TOKEN"],out)
}

func deploymentStatus(client *http.Client, base, token string, out io.Writer) int {
	get:=func(path string,auth bool)(map[string]json.RawMessage,error){
		req,e:=http.NewRequest(http.MethodGet,base+path,nil);if e!=nil{return nil,e}
		if auth{req.Header.Set("Authorization","Bearer "+token)}
		resp,e:=client.Do(req);if e!=nil{return nil,e};defer resp.Body.Close()
		if resp.StatusCode!=200{return nil,fmt.Errorf("unexpected status")}
		b,e:=io.ReadAll(io.LimitReader(resp.Body,16385));if e!=nil||len(b)>16384{return nil,fmt.Errorf("invalid response")}
		var v map[string]json.RawMessage
		e=json.Unmarshal(b,&v);return v,e
	}
	health,e:=get("/health",false);if e!=nil||len(health)!=1{return 1}
	var h string
	if json.Unmarshal(health["status"],&h)!=nil||(h!="running"&&h!="auth_required"){return 1}
	v,e:=get("/v3/status",true);if e!=nil{return 1}
	var s string
	if json.Unmarshal(v["status"],&s)!=nil{return 1}
	switch s{case "ok","closed","reconcile_required","auth_required":default:return 1}
	if (h=="auth_required")!=(s=="auth_required"){return 1}
	for _,k:=range []string{"clients","desired_symbols","upstream_symbols","limit","epoch"}{
		var n int64
		raw:=v[k]
		if len(raw)==0||string(raw)=="null"||json.Unmarshal(raw,&n)!=nil||n<0{return 1}
	}
	if json.NewEncoder(out).Encode(map[string]any{"process_liveness":true,"authenticated_status":s,"provider_checked":false,"market_data_ready":false})!=nil{return 1}
	if s=="ok"{return 0};return 2
}

// Verify a stopped local owner and free loopback port. The check releases
// both resources on return; it is not an account-wide exclusion guarantee.
func managedQuiescent(path string) error {
	v,e:=loadManagedConfig(path);if e!=nil{return e}
	lock,e:=owner.Acquire(v["LB_HUB_DATA"]);if e!=nil{return fmt.Errorf("data owner not quiescent")}
	defer lock.Release()
	ln,e:=net.Listen("tcp4","127.0.0.1:44131");if e!=nil{return fmt.Errorf("loopback port not quiescent")}
	return ln.Close()
}
