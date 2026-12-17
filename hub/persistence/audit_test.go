package persistence

import (
 "context"
 "errors"
 "testing"
)

func TestAuditSiblingRevisionFencesWithoutCopying(t *testing.T){
 ctx:=context.Background()
 s,k,r,_:=fixture(t)
 sibling:=auditSibling(k)
 other:=sibling;other.Namespace="other-account"
 bars:=[]Bar{row(60),row(120),row(180)}
 for _,key:=range []Series{k,sibling,other}{commit(t,s,key,bars,&Proof{r,"dense-v1:100"})}
 if err:=s.CommitPage(ctx,sibling,token(t,s,sibling),"page",100,bars);err!=nil{t.Fatal(err)}
 // Re-establish a dense proof directly after manifest to exercise both
 // paths on separate phases (normal dense commits drop manifests).
 commit(t,s,sibling,bars,&Proof{r,"dense-v1:100"})
 oldSibling:=token(t,s,sibling)
 n,cut,err:=s.BeginAuditObservation(ctx,k);if err!=nil{t.Fatal(err)}
 changed:=row(120);changed.Close=12
 if err=s.CommitAudit(ctx,k,n,cut,[]Bar{changed},&Proof{Range{120,120},"dense-v1:200"});err!=nil{t.Fatal(err)}
 v:=read(t,s,sibling,r)
 if v.Covered||len(v.Bars)!=3||v.Bars[1].Close!=11{t.Fatalf("sibling was copied or still trusted: %+v",v)}
 if !read(t,s,sibling,Range{60,60}).Covered||!read(t,s,sibling,Range{180,180}).Covered{t.Fatal("disjoint proof lost")}
 if !read(t,s,other,r).Covered{t.Fatal("other account disturbed")}
 if err=s.Commit(ctx,sibling,oldSibling,bars,&Proof{r,"old"});!errors.Is(err,ErrStale){t.Fatal("old sibling response survived",err)}
 if v=read(t,s,k,Range{120,120});!v.Covered||v.Bars[0].Close!=12{t.Fatal("source revision missing")}
}
func TestAuditSiblingEqualPreservesProofAndNewerCutRejectsOldAudit(t *testing.T){
 ctx:=context.Background();s,k,r,_:=fixture(t);sibling:=auditSibling(k)
 bars:=[]Bar{row(60),row(120),row(180)}
 commit(t,s,k,bars,&Proof{r,"dense-v1:100"})
 commit(t,s,sibling,bars,&Proof{r,"dense-v1:100"})
 n,cut,err:=s.BeginAuditObservation(ctx,k);if err!=nil{t.Fatal(err)}
 if err=s.CommitAudit(ctx,k,n,cut,bars,&Proof{r,"dense-v1:200"});err!=nil{t.Fatal(err)}
 if !read(t,s,sibling,r).Covered{t.Fatal("equal sibling proof revoked")}
 n,cut,err=s.BeginAuditObservation(ctx,k);if err!=nil{t.Fatal(err)}
 newer:=token(t,s,sibling)
 bars[1].Close=12
 if err=s.Commit(ctx,sibling,newer,bars,&Proof{r,"dense-v1:300"});err!=nil{t.Fatal(err)}
 if err=s.CommitAudit(ctx,k,n,cut,bars,&Proof{r,"dense-v1:200"});!errors.Is(err,ErrStale){t.Fatal("older audit accepted",err)}
 if v:=read(t,s,k,r);v.Bars[1].Close!=11{t.Fatal("stale audit mutated source")}
 if v:=read(t,s,sibling,r);!v.Covered||v.Bars[1].Close!=12{t.Fatal("newer sibling lost")}
}
func TestAuditSiblingDropsContradictedManifest(t *testing.T){
 ctx:=context.Background();s,k,r,_:=fixture(t);sibling:=auditSibling(k)
 bars:=[]Bar{row(60),row(120),row(180)}
 if err:=s.CommitPage(ctx,sibling,token(t,s,sibling),"old",100,bars);err!=nil{t.Fatal(err)}
 n,cut,err:=s.BeginAuditObservation(ctx,k);if err!=nil{t.Fatal(err)}
 bars[1].Volume++
 if err=s.CommitAudit(ctx,k,n,cut,bars,&Proof{r,"dense-v1:200"});err!=nil{t.Fatal(err)}
 if _,hit,err:=s.ReadPage(ctx,sibling,"old",0,300);err!=nil||hit{t.Fatal("stale page replay",err)}
}
func TestUnchangedSparsePageRevokesDenseProof(t *testing.T){
 ctx:=context.Background();s,k,r,_:=fixture(t)
 bars:=[]Bar{row(60),row(120),row(180)}
 commit(t,s,k,bars,&Proof{r,"dense-v1:100"})
 if err:=s.CommitPage(ctx,k,token(t,s,k),"sparse",200,[]Bar{bars[0],bars[2]});err!=nil{t.Fatal(err)}
 if v:=read(t,s,k,r);v.Covered||len(v.Bars)!=3{t.Fatal("sparse page retained false proof or deleted rows")}
 if _,hit,err:=s.ReadPage(ctx,k,"sparse",0,300);err!=nil||hit{t.Fatal("page omitted retained identity",err)}
}
func TestSparseAuditInvalidatesBothViewsWithoutDeletingRows(t *testing.T){
 ctx:=context.Background();s,k,r,_:=fixture(t);sibling:=auditSibling(k)
 bars:=[]Bar{row(60),row(120),row(180)}
 for _,key:=range []Series{k,sibling}{commit(t,s,key,bars,&Proof{r,"dense-v1:100"})}
 n,cut,err:=s.BeginAuditObservation(ctx,k);if err!=nil{t.Fatal(err)}
 if err=s.InvalidateAuditObservation(ctx,k,n,cut,r);err!=nil{t.Fatal(err)}
 for _,key:=range []Series{k,sibling}{if v:=read(t,s,key,r);v.Covered||len(v.Bars)!=3{t.Fatal("invalid page retained proof or deleted rows")}}
}
