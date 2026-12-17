package persistence

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
)

func fixture(t *testing.T) (*Store,Series,Range,string) {
	t.Helper()
	path:=filepath.Join(t.TempDir(),"market.db")
	s,err:=Open(context.Background(),path)
	if err!=nil { t.Fatal(err) }
	t.Cleanup(func(){s.Close()})
	return s,Series{"account-a/feed-a","SOXL.US","1m","none","all"},Range{60,180},path
}
func row(ts int64) Bar { return Bar{Time:ts,Session:"Intraday",Open:10,High:12,Low:9,Close:11,Volume:100} }
func token(t *testing.T,s *Store,k Series) int64 {
	t.Helper()
	n,err:=s.BeginObservation(context.Background(),k)
	if err!=nil { t.Fatal(err) }
	return n
}
func commit(t *testing.T,s *Store,k Series,b []Bar,p *Proof) {
	t.Helper()
	if err:=s.Commit(context.Background(),k,token(t,s,k),b,p);err!=nil { t.Fatal(err) }
}
func read(t *testing.T,s *Store,k Series,r Range) Snapshot {
	t.Helper()
	v,err:=s.ReadRange(context.Background(),k,r)
	if err!=nil { t.Fatal(err) }
	return v
}

func TestRestartAndNamespaceIsolation(t *testing.T) {
	ctx:=context.Background()
	s,k,r,path:=fixture(t)
	bars:=[]Bar{row(60),row(120),row(180)}
	commit(t,s,k,bars,&Proof{r,"fixture-verified"})
	if err:=s.Close();err!=nil { t.Fatal(err) }
	reopened,err:=Open(ctx,path)
	if err!=nil { t.Fatal(err) }
	defer reopened.Close()
	got:=read(t,reopened,k,r)
	if !got.Covered || len(got.Bars)!=3 || got.Bars[1].Time!=120 { t.Fatalf("restart: %+v",got) }
	for _,other:=range []Series{
		{"account-b/feed-a",k.Symbol,k.Period,k.Adjust,k.Session},
		{k.Namespace,k.Symbol,k.Period,"forward",k.Session},
		{k.Namespace,k.Symbol,k.Period,k.Adjust,"intraday"},
		{k.Namespace,k.Symbol,"5m",k.Adjust,k.Session},
	} {
		if v:=read(t,reopened,other,r);v.Covered || len(v.Bars)!=0 { t.Fatalf("leak: %+v",v) }
	}
}

func TestRowsDoNotProveCoverage(t *testing.T) {
	s,k,r,_:=fixture(t)
	commit(t,s,k,[]Bar{row(60),row(180)},nil)
	if v:=read(t,s,k,r);v.Covered || len(v.Bars)!=2 { t.Fatalf("unexpected coverage: %+v",v) }
}

func TestStaleObservationAndDirty(t *testing.T) {
	ctx:=context.Background()
	s,k,r,_:=fixture(t)
	commit(t,s,k,[]Bar{row(60)},&Proof{r,"verified"})
	old:=token(t,s,k)
	newer:=token(t,s,k)
	b:=row(60);b.Close=12
	if err:=s.Commit(ctx,k,newer,[]Bar{b},nil);err!=nil { t.Fatal(err) }
	if err:=s.Commit(ctx,k,old,[]Bar{row(60)},nil);!errors.Is(err,ErrStale) { t.Fatalf("old response: %v",err) }
	if err:=s.Commit(ctx,k,newer,[]Bar{b},nil);!errors.Is(err,ErrStale) { t.Fatalf("replayed token: %v",err) }
	v:=read(t,s,k,r)
	if v.Covered || v.Bars[0].Close!=12 || v.Bars[0].Revision!=1 { t.Fatalf("revision: %+v",v) }
	commit(t,s,k,[]Bar{b},&Proof{r,"verified-again"})
	old=token(t,s,k)
	if err:=s.MarkDirty(ctx,k,Range{120,120});err!=nil { t.Fatal(err) }
	if err:=s.Commit(ctx,k,old,[]Bar{b},&Proof{r,"late"});!errors.Is(err,ErrStale) { t.Fatal(err) }
	if v=read(t,s,k,r);v.Covered || v.Bars[0].Revision!=1 { t.Fatalf("dirty: %+v",v) }
}

func TestAtomicRollbackOnOmissionAndInvalidRows(t *testing.T) {
	ctx:=context.Background()
	s,k,r,_:=fixture(t)
	commit(t,s,k,[]Bar{row(60),row(120)},&Proof{r,"verified"})
	b:=row(60);b.Close=12
	err:=s.Commit(ctx,k,token(t,s,k),[]Bar{b},&Proof{r,"omission"})
	if !errors.Is(err,ErrCoverage) { t.Fatalf("omission: %v",err) }
	v:=read(t,s,k,r)
	if !v.Covered || len(v.Bars)!=2 || v.Bars[0].Close!=11 || v.Bars[0].Revision!=0 { t.Fatalf("partial commit: %+v",v) }
	bad:=row(180);bad.Volume=-1
	for _,bars:=range [][]Bar{{b,bad},{b,b}} {
		if err=s.Commit(ctx,k,token(t,s,k),bars,nil);!errors.Is(err,ErrInvalid) { t.Fatalf("invalid: %v",err) }
	}
	if v=read(t,s,k,r);!v.Covered || len(v.Bars)!=2 || v.Bars[0].Close!=11 { t.Fatalf("invalid batch mutated state: %+v",v) }
}

func TestExplicitEmptyCoverageAndDisjointInvalidation(t *testing.T) {
	ctx:=context.Background()
	s,k,r,_:=fixture(t)
	commit(t,s,k,nil,&Proof{r,"confirmed-no-data"})
	if v:=read(t,s,k,r);!v.Covered || len(v.Bars)!=0 { t.Fatalf("empty: %+v",v) }
	if err:=s.MarkDirty(ctx,k,Range{200,300});err!=nil { t.Fatal(err) }
	if !read(t,s,k,r).Covered { t.Fatal("disjoint invalidation erased proof") }
	if err:=s.MarkDirty(ctx,k,Range{120,120});err!=nil { t.Fatal(err) }
	if read(t,s,k,r).Covered { t.Fatal("dirty range remains covered") }
}
