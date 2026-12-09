package runtime

import(
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"net/url"
	"regexp"
	"runtime"
	"strings"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/owner"
	"github.com/longbridge/openapi-go/oauth"
)
var clientIDPattern=regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
func validOAuthClientID(id string)bool{return clientIDPattern.MatchString(id)}
func liveDataDir(dir string)(string,error){
	if dir!=""{return dir,nil}
	base,e:=os.UserConfigDir();if e!=nil{return "",fmt.Errorf("set LB_HUB_DATA")}
	return filepath.Join(base,"longbridge-hub-v3"),nil
}
var errAuthRequired=errors.New("auth_required")

// SDK v0.33.0 has no load-only Build. Inspect its documented cache shape
// without exposing token values, then use an already-canceled context for
// Build's local, unexpired cache branch. A changed cache cannot trigger
// an interactive authorization or refresh request with a live context.
// In the rare race the SDK may briefly bind its callback listener, but
// no authorization URL is emitted and the canceled flow terminates.
func cachedOAuthUsable(home,id string,now time.Time)bool{
	if !validOAuthClientID(id)||!filepath.IsAbs(home){return false}
	path:=home
	for _,part:=range []string{".longbridge","openapi","tokens"}{
		path=filepath.Join(path,part)
		s,e:=os.Lstat(path);if e!=nil||!s.IsDir()||s.Mode()&os.ModeSymlink!=0{return false}
	}
	path=filepath.Join(path,id)
	s,e:=os.Lstat(path)
	if e!=nil||!s.Mode().IsRegular()||s.Size()>32768||s.Size()==0||(runtime.GOOS!="windows"&&s.Mode().Perm()&0077!=0){return false}
	f,e:=os.Open(path);if e!=nil{return false};defer f.Close()
	b,e:=io.ReadAll(io.LimitReader(f,32769));if e!=nil||len(b)>32768{return false}
	var v struct{AccessToken string `json:"access_token"`;ExpiresAt int64 `json:"expires_at"`}
	return json.Unmarshal(b,&v)==nil&&strings.TrimSpace(v.AccessToken)!=""&&v.ExpiresAt>now.Unix()
}
func loadCachedOAuth(id string,now time.Time)(*oauth.OAuth,error){
	home,e:=os.UserHomeDir()
	if e!=nil||!cachedOAuthUsable(home,id,now){return nil,errAuthRequired}
	ctx,cancel:=context.WithCancel(context.Background());cancel()
	o:=oauth.New(id).OnOpenURL(func(string){})
	if e=o.Build(ctx);e!=nil{return nil,errAuthRequired}
	return o,nil
}
func authRequiredHandler(token string)http.Handler{
	return http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){
		w.Header().Set("Cache-Control","no-store")
		w.Header().Set("Content-Type","application/json")
		write:=func(code int,v any){w.WriteHeader(code);_ = json.NewEncoder(w).Encode(v)}
		if r.URL.Path!="/health"&&(len(token)<16||subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")),[]byte("Bearer "+token))!=1){
			write(401,map[string]string{"error":"unauthorized"});return
		}
		switch r.URL.Path{
		case "/health","/v3/status":
			if r.Method!="GET"{w.Header().Set("Allow","GET");write(405,map[string]string{"error":"method_not_allowed"});return}
			if r.URL.RawQuery!=""{write(400,map[string]string{"error":"invalid_request"});return}
			if r.URL.Path=="/health"{write(200,map[string]string{"status":"auth_required"});return}
			write(200,map[string]any{"status":"auth_required","clients":0,"desired_symbols":0,"upstream_symbols":0,"limit":0,"epoch":0});return
		default:
			write(503,map[string]string{"error":"auth_required"})
		}
	})
}
// Installed configuration is parsed as data, never sourced as shell. An
// explicit client ID in the environment selects manual mode instead.
func authSettings(path string)(string,string,error){
	id,dir:=os.Getenv("LB_CLIENT_ID"),os.Getenv("LB_HUB_DATA")
	if path!=""{
		values,e:=loadManagedConfig(path);if e!=nil{return "","",e}
		id,dir=values["LB_CLIENT_ID"],values["LB_HUB_DATA"]
	}else if id==""{
		base,e:=os.UserConfigDir();if e!=nil{return "","",e}
		values,e:=loadManagedValues(filepath.Join(base,"longbridge-hub-v3","hub.env"))
		if e!=nil{return "","",fmt.Errorf("set LB_CLIENT_ID or configure the private installed V3 hub.env")}
		id=values["LB_CLIENT_ID"]
		if dir==""{dir=values["LB_HUB_DATA"]}
		if dir==""{home,e:=os.UserHomeDir();if e!=nil{return "","",e};dir=filepath.Join(home,".longbridge-hub-v3")}
	}
	if !validOAuthClientID(id){return "","",fmt.Errorf("set a registered LB_CLIENT_ID")}
	dir,e:=liveDataDir(dir);return id,dir,e
}
func runAuth(parent context.Context,out io.Writer,path string)error{
	// Only an explicitly invoked auth command may register a client.
	// An environment client ID without a file remains manual mode.
	if path=="" && os.Getenv("LB_CLIENT_ID")=="" {
		var e error
		path,e=installedAuthConfig()
		if e!=nil{return e}
	}
	var id,dir string
	var proxy *url.URL
	var e error
	if path!=""{
		var values map[string]string
		values,e=loadManagedConfig(path)
		if e!=nil{return e}
		id,dir=values["LB_CLIENT_ID"],values["LB_HUB_DATA"]
		proxy,e=readUpstreamProxy(func(k string)string{return values[k]})
	}else{
		id,dir,e=authSettings(path)
		if e!=nil{return e}
		proxy,e=readUpstreamProxy(os.Getenv)
	}
	if e!=nil{return e}
	lock,e:=owner.Acquire(dir);if e!=nil{return fmt.Errorf("stop V3 and all other account owners before auth: %w",e)}
	defer lock.Release()
	ln,e:=net.Listen("tcp4","127.0.0.1:44131");if e!=nil{return fmt.Errorf("stop V3 before auth: cannot reserve loopback port")}
	defer ln.Close()
	ctx,cancel:=context.WithTimeout(parent,5*time.Minute);defer cancel()
	if e=applyUpstreamProxy(proxy);e!=nil{return e}
	if path!=""{
		id,e=ensureManagedClient(ctx,path,dir,func(c context.Context)(string,error){return registerProductionClientWithProxy(c,proxy)})
		if e!=nil{return e}
	}
	o:=oauth.New(id).OnOpenURL(func(u string){fmt.Fprintln(out,"Authorize in your browser:",u)})
	if e=o.Build(ctx);e!=nil{return fmt.Errorf("OAuth authorization failed")}
	home,e:=os.UserHomeDir()
	if e!=nil||!cachedOAuthUsable(home,id,time.Now()){return fmt.Errorf("OAuth cache not verified; inspect local permissions")}
	_,e=fmt.Fprintln(out,"OAuth cache available. Restart V3; provider permissions have not been verified.")
	return e
}
