package runtime

import (
	"context"
	"net"
	"net/http"
	"io"
	"strings"
	"os"
	"path/filepath"
	"testing"
	"time"
	"github.com/longbridge/openapi-go/quote"
)

func TestEmbeddedRuntimeRejectsMissingFactory(t *testing.T){
	v:=map[string]string{"LB_HUB_DATA":t.TempDir(),"LB_HUB_TOKEN":"embedded-fixture-token","LB_CLIENT_ID":"fixture"}
	if _,e:=New(Config{Values:v});e==nil{t.Fatal("implicit SDK factory admitted")}
	delete(v,"LB_CLIENT_ID");v["LB_HUB_LAN_LISTEN"]="192.168.1.1:44431"
	if _,e:=New(Config{Values:v});e==nil{t.Fatal("LAN admitted")}
}

func TestEmbeddedRuntimeLifecycle(t *testing.T){
	ln,e:=net.Listen("tcp4","127.0.0.1:44131");if e!=nil{t.Fatal(e)};ln.Close()
	t.Setenv("LB_HUB_TOKEN","host-token-untouched")
	t.Setenv("HTTPS_PROXY","http://host-proxy.invalid:8080")
	defaultClient:=http.DefaultClient
	dir:=t.TempDir()
	v:=map[string]string{"LB_HUB_DATA":dir,"LB_HUB_TOKEN":"embedded-fixture-token","LB_CLIENT_ID":"fixture"}
	calls:=0
	factory:=func(ctx context.Context,o QuoteOptions)(*quote.QuoteContext,string,func(),error){
		calls++
		if o.ClientID!="fixture"||o.ProxyURL!=""{t.Error("unexpected injected values")}
		// Owner/port acquired before the factory is invoked.
		if l,e:=net.Listen("tcp4","127.0.0.1:44131");e==nil{l.Close();t.Error("port not reserved")}
		return nil,"",nil,ErrAuthRequired
	}
	r,e:=New(Config{Values:v,QuoteFactory:factory});if e!=nil{t.Fatal(e)}
	v["LB_CLIENT_ID"]="changed"
	ctx,cancel:=context.WithTimeout(context.Background(),15*time.Second);defer cancel()
	defer r.Close(ctx)
	if e=r.Start(ctx);e!=nil{t.Fatal(e)}
	if r.Status().State!="auth_required"||calls!=1{t.Fatal(r.Status(),calls)}
	tr:=&http.Transport{Proxy:nil};defer tr.CloseIdleConnections()
	client:=&http.Client{Transport:tr,Timeout:time.Second}
	req,_:=http.NewRequestWithContext(ctx,"GET",r.Status().Address+"/v3/status",nil)
	req.Header.Set("Authorization","Bearer embedded-fixture-token")
	resp,e:=client.Do(req);if e!=nil{t.Fatal(e)}
	body,e:=io.ReadAll(resp.Body);resp.Body.Close()
	if e!=nil||resp.StatusCode!=200||!strings.Contains(string(body),"auth_required"){t.Fatal(resp.StatusCode,string(body),e)}
	req,_=http.NewRequestWithContext(ctx,"GET",r.Status().Address+"/v3/status",nil)
	req.Header.Set("Authorization","Bearer host-token-untouched")
	resp,e=client.Do(req);if e!=nil{t.Fatal(e)};resp.Body.Close()
	if resp.StatusCode!=401{t.Fatal("host token admitted")}
	tr.CloseIdleConnections()
	if os.Getenv("LB_HUB_TOKEN")!="host-token-untouched"||os.Getenv("HTTPS_PROXY")!="http://host-proxy.invalid:8080"||http.DefaultClient!=defaultClient{t.Fatal("host globals changed")}
	second,e:=New(Config{Values:map[string]string{"LB_HUB_DATA":t.TempDir(),"LB_HUB_TOKEN":"second-fixture-token","LB_CLIENT_ID":"fixture"},QuoteFactory:factory});if e!=nil{t.Fatal(e)}
	if e=second.Start(ctx);e==nil||calls!=1{t.Fatal("competing owner reached SDK")}
	if e=r.Close(ctx);e!=nil{t.Fatal(e)}
	if r.Status().State!="closed"{t.Fatal(r.Status())}
	if e=r.Start(ctx);e==nil{t.Fatal("closed runtime reused")}
	ln,e=net.Listen("tcp4","127.0.0.1:44131");if e!=nil{t.Fatal("port not released",e)};ln.Close()
	if _,e=os.Stat(filepath.Join(dir,"market.db"));!os.IsNotExist(e){t.Fatal("offline runtime created DB")}
}
