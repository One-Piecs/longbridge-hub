package persistence

import (
	"context"
	"testing"
)

func TestVerifiedBatchRevisionAcrossChunks(t *testing.T){
	s,k,_,_:=fixture(t)
	bars:=make([]Bar,150)
	for i:=range bars{bars[i]=row(int64(i+1)*60)}
	r:=Range{60,9000}
	commit(t,s,k,bars,&Proof{r,"verified"})
	for _,i:=range []int{0,63,64,127,149}{bars[i].Close=12}
	commit(t,s,k,bars,&Proof{r,"revised"})
	commit(t,s,k,bars,&Proof{r,"unchanged"})
	got:=read(t,s,k,r)
	if !got.Covered || len(got.Bars)!=150{t.Fatalf("batch coverage %+v",got)}
	for i,b:=range got.Bars{
		want:=int64(0)
		if bars[i].Close==12{want=1}
		if b.Close!=bars[i].Close || b.Revision!=want{t.Fatalf("row %d: %+v expected revision %d",i,b,want)}
	}
	// Invalid omission in the final chunk must roll back all earlier chunks.
	bars[0].Close=10
	err:=s.Commit(context.Background(),k,token(t,s,k),bars[:149],&Proof{r,"omits-last"})
	if err!=ErrCoverage{t.Fatalf("omission: %v",err)}
	got=read(t,s,k,r)
	if !got.Covered || len(got.Bars)!=150 || got.Bars[0].Close!=12 || got.Bars[0].Revision!=1{t.Fatal("chunk rollback failed")}
}


// Exercise the exact large closed-prefix shape used by a 1000-row
// Fresh response: repeated full chunks and a final partial chunk.
func TestFreshWindowBatch999RevisionsAndRollback(t *testing.T) {
 ctx:=t.Context()
 s,k,_,_:=fixture(t)
 bars:=make([]Bar,999)
 for i:=range bars{bars[i]=row(int64(i+1)*60)}
 r:=Range{60,999*60}
 proof:=&Proof{r,"dense-v1:100"}
 write:=func(b []Bar,age int64){
  t.Helper()
  n,sibling,err:=s.BeginAuditObservation(ctx,k);if err!=nil{t.Fatal(err)}
  if err=s.CommitFreshWindow(ctx,k,n,sibling,b,age,proof);err!=nil{t.Fatal(err)}
 }
 write(bars,100)
 // Change both ends, chunk boundaries, and nullable turnover.
 changed:=map[int]bool{0:true,63:true,64:true,127:true,128:true,959:true,960:true,998:true}
 turnover:=123.5
 for i:=range changed{bars[i].Close=12;bars[i].Turnover=&turnover}
 write(bars,101)
 write(bars,102)
 got,age,ok,err:=s.ReadPageWithAge(ctx,k,LatestObservedWindow,100,103)
 if err!=nil||!ok||age!=102||len(got)!=len(bars){t.Fatal("manifest",age,ok,err,len(got))}
 for i,b:=range got{
  want:=int64(0);if changed[i]{want=1}
  if b.Time!=bars[i].Time||b.Session!=bars[i].Session||!equalPageValue(b,bars[i])||b.Revision!=want{t.Fatal("row or revision",i,b)}
 }
 // An interior omission fails after all chunks have executed.
 // Neither the modified prefix nor generation/manifest changes may commit.
 bad:=append(append([]Bar(nil),bars[:500]...),bars[501:]...)
 bad[0].Close=10
 n,sibling,err:=s.BeginAuditObservation(ctx,k);if err!=nil{t.Fatal(err)}
 if err=s.CommitFreshWindow(ctx,k,n,sibling,bad,103,nil);err!=ErrCoverage{t.Fatal("omission",err)}
 after:=read(t,s,k,r)
 if !after.Covered||len(after.Bars)!=999||after.Bars[0].Close!=12||after.Bars[0].Revision!=1{t.Fatal("partial commit")}
 _,age,ok,err=s.ReadPageWithAge(ctx,k,LatestObservedWindow,100,104)
 if err!=nil||!ok||age!=102{t.Fatal("manifest rollback",age,ok,err)}
}
