package persistence

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestExclusiveOwner(t *testing.T){
	ctx:=context.Background()
	path:=filepath.Join(t.TempDir(),"market.db")
	s,err:=Open(ctx,path)
	if err!=nil{t.Fatal(err)}
	defer s.Close()
	if other,err:=Open(ctx,path);err==nil{other.Close();t.Fatal("second owner admitted")}
	// A distinct OS process must also be rejected.
	cmd:=exec.Command(os.Args[0],"-test.run=^TestOwnerChild$")
	cmd.Env=append(os.Environ(),"CACHE_OWNER_CHILD_PATH="+path,"CACHE_OWNER_CHILD_EXPECT=blocked")
	if out,err:=cmd.CombinedOutput();err!=nil{t.Fatalf("child: %v %s",err,out)}
	if err=s.Close();err!=nil{t.Fatal(err)}
	cmd=exec.Command(os.Args[0],"-test.run=^TestOwnerChild$")
	cmd.Env=append(os.Environ(),"CACHE_OWNER_CHILD_PATH="+path,"CACHE_OWNER_CHILD_EXPECT=open")
	if out,err:=cmd.CombinedOutput();err!=nil{t.Fatalf("child open: %v %s",err,out)}
	again,err:=Open(ctx,path)
	if err!=nil{t.Fatal(err)}
	defer again.Close()
}

func TestOwnerChild(t *testing.T){
	path:=os.Getenv("CACHE_OWNER_CHILD_PATH")
	if path==""{return}
	s,err:=Open(context.Background(),path)
	if os.Getenv("CACHE_OWNER_CHILD_EXPECT")=="blocked"{
		if err==nil{s.Close();t.Fatal("child opened locked cache")}
		return
	}
	if err!=nil{t.Fatal(err)}
	// Intentionally do not close: process exit must release the OS lock.
	if s==nil{t.Fatal("no store")}
}

func TestPruneFencesOnlyAffectedSeries(t *testing.T){
	ctx:=context.Background()
	s,k,r,_:=fixture(t)
	other:=k;other.Symbol="SOXS.US"
	commit(t,s,k,[]Bar{row(60),row(120),row(180)},&Proof{r,"fixture"})
	commit(t,s,other,[]Bar{row(180)},&Proof{Range{180,180},"fixture"})
	old:=token(t,s,k);unrelated:=token(t,s,other)
	n,err:=s.PruneOldest(ctx,120,1)
	if err!=nil || n!=1{t.Fatalf("prune %d %v",n,err)}
	v:=read(t,s,k,r)
	if v.Covered || len(v.Bars)!=2 || v.Bars[0].Time!=120{t.Fatalf("prune state %+v",v)}
	if err=s.Commit(ctx,k,old,[]Bar{row(60)},nil);!errors.Is(err,ErrStale){t.Fatalf("evicted row resurrected: %v",err)}
	if err=s.Commit(ctx,other,unrelated,[]Bar{row(180)},&Proof{Range{180,180},"fixture"});err!=nil{t.Fatal(err)}
}

func TestConfigureLimitAndUsage(t *testing.T){
	ctx:=context.Background()
	s,k,_,_:=fixture(t)
	if err:=s.ConfigureLimit(ctx,2*1024*1024);err!=nil{t.Fatal(err)}
	commit(t,s,k,[]Bar{row(60)},nil)
	u,err:=s.Usage(ctx)
	if err!=nil || u.UsedBytes<=0 || u.AllocatedBytes<u.UsedBytes{t.Fatalf("usage %+v %v",u,err)}
	if err=s.Checkpoint(ctx);err!=nil{t.Fatal(err)}
	if err=s.ConfigureLimit(ctx,1);err==nil{t.Fatal("impossible limit accepted")}
}
