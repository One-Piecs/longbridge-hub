package main

import(
	"context"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)
func TestChildPipeLifetime(t *testing.T){
	token:=strings.Repeat("a",64)
	for _,extra:=range []string{"","unexpected"}{
		r,w:=io.Pipe()
		go func(){_,_=io.WriteString(w,token+"\n")}()
		ctx,cancel,got,e:=childPipe(context.Background(),r)
		if e!=nil||got!=token||ctx.Err()!=nil{t.Fatal("handshake failed",e)}
		if extra!=""{go func(){_,_=io.WriteString(w,extra);w.Close()}()}else{w.Close()}
		select{case <-ctx.Done():case <-time.After(time.Second):t.Fatal("parent close not propagated")}
		cancel();r.Close()
	}
	for _,bad:=range []string{"","short\n",strings.Repeat("Z",64)+"\n",strings.Repeat("a",64)+"x"}{
		if _,cancel,_,e:=childPipe(context.Background(),strings.NewReader(bad));e==nil{cancel();t.Fatal("invalid handshake accepted")}
	}
}
func TestChildInstallationBoundary(t *testing.T){
	home:=t.TempDir()
	t.Setenv("HOME",home)
	t.Setenv("USERPROFILE",home)
	t.Setenv("LOCALAPPDATA",filepath.Join(home,"local"))
	cfg,data,app,e:=childInstallation();if e!=nil{t.Fatal(e)}
	for _,p:=range []string{filepath.Dir(cfg),data,app}{if e=os.MkdirAll(p,0700);e!=nil{t.Fatal(e)}}
	base:="LB_CLIENT_ID=\nLB_HUB_TOKEN=fixture-local-service-token\nLB_HUB_DATA="+data+"\nLB_HUB_PERSIST=0\n"
	if e=os.WriteFile(cfg,[]byte(base),0600);e!=nil{t.Fatal(e)}
	if _,e=childValues(cfg);e!=nil{t.Fatal(e)}
	if _,e=childValues(filepath.Join(home,"other.env"));e==nil{t.Fatal("arbitrary config admitted")}
	pending:=filepath.Join(app,"upgrade.pending")
	if e=os.WriteFile(pending,[]byte("fixture"),0600);e!=nil{t.Fatal(e)}
	if _,e=childValues(cfg);e==nil{t.Fatal("pending upgrade admitted")}
	if e=os.Remove(pending);e!=nil{t.Fatal(e)}
	if e=os.WriteFile(cfg,[]byte(strings.Replace(base,data,filepath.Join(home,"wrong"),1)),0600);e!=nil{t.Fatal(e)}
	if _,e=childValues(cfg);e==nil{t.Fatal("data override admitted")}
	if runtime.GOOS!="windows"{
		if e=os.WriteFile(cfg,[]byte(base),0600);e!=nil{t.Fatal(e)}
		if e=os.Chmod(cfg,0644);e!=nil{t.Fatal(e)}
		if _,e=childValues(cfg);e==nil{t.Fatal("public config admitted")}
	}
}
