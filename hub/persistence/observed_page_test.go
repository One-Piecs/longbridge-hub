package persistence

import (
 "context"
 "testing"
)

func TestObservedSubsetDoesNotRevokeSiblingForReusedPrefix(t *testing.T){
 ctx:=context.Background();s,k,r,_:=fixture(t);sibling:=auditSibling(k)
 rows:=[]Bar{row(60),row(120),row(180)}
 commit(t,s,k,rows,&Proof{r,"dense-v1:100"})
 other:=append([]Bar(nil),rows...);other[0].Close=12
 commit(t,s,sibling,other,&Proof{r,"dense-v1:100"})
 n,cut,err:=s.BeginAuditObservation(ctx,k);if err!=nil{t.Fatal(err)}
 if err=s.CommitObserved(ctx,k,n,cut,rows,&Proof{r,"dense-v1:100"},rows[1:]);err!=nil{t.Fatal(err)}
 if !read(t,s,sibling,r).Covered{t.Fatal("cached prefix treated as new evidence")}
}
func TestFreshComparePreservesNewerCutAndRows(t *testing.T){
 ctx:=context.Background();s,k,r,_:=fixture(t);sibling:=auditSibling(k)
 rows:=[]Bar{row(60),row(120),row(180)}
 for _,v:=range []Series{k,sibling}{commit(t,s,v,rows,&Proof{r,"dense-v1:100"})}
 cut,err:=s.CaptureRejectionCut(ctx,k);if err!=nil{t.Fatal(err)}
 n,err:=s.CompareObservedPage(ctx,k,cut,rows);if err!=nil||n!=0{t.Fatal(n,err)}
 newer:=append([]Bar(nil),rows...);newer[1].Close=12
 commit(t,s,sibling,newer,&Proof{r,"dense-v1:200"})
 n,err=s.CompareObservedPage(ctx,k,cut,newer);if err!=nil||n!=1{t.Fatal(n,err)}
 if v:=read(t,s,k,r);v.Covered||v.Bars[1].Close!=11{t.Fatal("fresh wrote rows or retained proof")}
 if v:=read(t,s,sibling,r);!v.Covered||v.Bars[1].Close!=12{t.Fatal("newer sibling disturbed")}
}
func TestObservedNativePageRevokesSiblingManifest(t *testing.T){
 ctx:=context.Background();s,k,_,_:=fixture(t);sibling:=auditSibling(k)
 rows:=[]Bar{row(60),row(180)}
 if err:=s.CommitPage(ctx,sibling,token(t,s,sibling),"old",100,rows);err!=nil{t.Fatal(err)}
 n,cut,err:=s.BeginAuditObservation(ctx,k);if err!=nil{t.Fatal(err)}
 rows[1].Close=12
 if err=s.CommitObservedPage(ctx,k,n,cut,"new",200,rows);err!=nil{t.Fatal(err)}
 if _,hit,err:=s.ReadPage(ctx,sibling,"old",0,300);err!=nil||hit{t.Fatal("sibling stale manifest",err)}
}
