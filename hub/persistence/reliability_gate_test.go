package persistence

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"modernc.org/sqlite"
)

func TestSQLiteFullRollsBackObservation(t *testing.T) {
	ctx:=context.Background()
	s,k,r,_:=fixture(t)
	commit(t,s,k,[]Bar{row(60),row(120),row(180)},&Proof{r,"verified"})
	var pages int64
	if err:=s.db.QueryRowContext(ctx,"PRAGMA page_count").Scan(&pages);err!=nil{t.Fatal(err)}
	var actual int64
	if err:=s.db.QueryRowContext(ctx,fmt.Sprintf("PRAGMA max_page_count=%d",pages+2)).Scan(&actual);err!=nil{t.Fatal(err)}
	if actual!=pages+2{t.Fatalf("fault injection cap %d",actual)}
	bars:=make([]Bar,10000)
	for i:=range bars{bars[i]=row(int64(i+1)*60)}
	bars[0].Close=12
	err:=s.Commit(ctx,k,token(t,s,k),bars,&Proof{Range{60,600000},"new-proof"})
	var sqlErr *sqlite.Error
	if !errors.As(err,&sqlErr) || sqlErr.Code()&255!=13 {t.Fatalf("expected SQLITE_FULL (13), got %v",err)}
	got:=read(t,s,k,r)
	if !got.Covered || len(got.Bars)!=3 || got.Bars[0].Close!=11 || got.Bars[0].Revision!=0{t.Fatalf("partial transaction survived: %+v",got)}
	extra:=read(t,s,k,Range{240,600000})
	if extra.Covered || len(extra.Bars)!=0{t.Fatalf("failed write leaked %d rows",len(extra.Bars))}
}

func TestPersistenceKilledProcessRecovery(t *testing.T){
	path:=filepath.Join(t.TempDir(),"market.db")
	cmd:=exec.Command(os.Args[0],"-test.run=^TestPersistenceCrashChild$")
	cmd.Env=append(os.Environ(),"HUB_CACHE_CRASH_CHILD="+path)
	// The child exits without Close/EndRun after a durable commit. This
	// exercises the OS release and unclean-run proof invalidation.
	if out,err:=cmd.CombinedOutput();err!=nil{t.Fatalf("crash child: %v %s",err,out)}
	ctx:=context.Background()
	s,err:=Open(ctx,path)
	if err!=nil{t.Fatal(err)}
	defer s.Close()
	if err=s.BeginRun(ctx);err!=nil{t.Fatal(err)}
	k:=Series{"crash-account","SOXL.US","1m","none","all"}
	v:=read(t,s,k,Range{60,180})
	if v.Covered || len(v.Bars)!=3{t.Fatalf("unclean recovery %+v",v)}
	bars,hit,err:=s.ReadPage(ctx,k,"exact",1,1000)
	if err!=nil || hit || len(bars)!=0{t.Fatalf("unclean page proof survived: %v %v",hit,err)}
}

func TestPersistenceCrashChild(t *testing.T){
	path:=os.Getenv("HUB_CACHE_CRASH_CHILD")
	if path==""{return}
	ctx:=context.Background()
	s,err:=Open(ctx,path)
	if err!=nil{t.Fatal(err)}
	if err=s.BeginRun(ctx);err!=nil{t.Fatal(err)}
	k:=Series{"crash-account","SOXL.US","1m","none","all"}
	bars:=[]Bar{row(60),row(120),row(180)}
	commit(t,s,k,bars,&Proof{Range{60,180},"verified"})
	if err=s.CommitPage(ctx,k,token(t,s,k),"exact",100,bars);err!=nil{t.Fatal(err)}
	os.Exit(0)
}

func TestPersistenceReadLatencyGate(t *testing.T){
	if os.Getenv("LB_HUB_RUN_PERF")!="1"{t.Skip("isolated performance job only")}
	ctx:=context.Background()
	s,k,_,_:=fixture(t)
	if err:=s.ConfigureLimit(ctx,64*1024*1024);err!=nil{t.Fatal(err)}
	bars:=make([]Bar,10000)
	for i:=range bars{bars[i]=row(int64(i+1)*60)}
	commit(t,s,k,bars,&Proof{Range{60,600000},"fixture"})
	for _,tc:=range []struct{n int; limit time.Duration}{{1000,10*time.Millisecond},{10000,50*time.Millisecond}}{
		t.Run(fmt.Sprint(tc.n),func(t *testing.T){
			r:=Range{60,int64(tc.n)*60}
			var samples []time.Duration
			for i:=0;i<45;i++{
				start:=time.Now()
				got,err:=s.ReadRange(ctx,k,r)
				elapsed:=time.Since(start)
				if err!=nil || !got.Covered || len(got.Bars)!=tc.n || got.Bars[tc.n-1].Time!=r.To{t.Fatalf("read %d: %v",len(got.Bars),err)}
				if i>=5{samples=append(samples,elapsed)}
			}
			slices.Sort(samples)
			p95:=samples[(95*len(samples)+99)/100-1]
			t.Logf("GATE sqlite_read rows=%d samples=%d p95=%s limit=%s",tc.n,len(samples),p95,tc.limit)
			if p95>tc.limit{t.Errorf("p95 %s exceeds %s",p95,tc.limit)}
		})
	}
}
