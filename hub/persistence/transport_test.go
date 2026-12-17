package persistence

import (
 "context"
 "errors"
 "testing"
)
func TestTransportRevocationKeepsAllRowsAndFencesAllViews(t *testing.T){
 ctx:=context.Background();s,k,r,_:=fixture(t)
 bars:=[]Bar{row(60),row(120),row(180)}
 sibling:=auditSibling(k)
 other:=k;other.Namespace="other"
 for _,v:=range []Series{k,sibling,other}{commit(t,s,v,bars,&Proof{r,"dense-v1:100"})}
 if err:=s.CommitPage(ctx,sibling,token(t,s,sibling),"page",100,bars);err!=nil{t.Fatal(err)}
 old:=token(t,s,k)
 if err:=s.RevokeTransportProofs(ctx);err!=nil{t.Fatal(err)}
 for _,v:=range []Series{k,sibling,other}{
  got:=read(t,s,v,r)
  if got.Covered||len(got.Bars)!=3{t.Fatalf("proof or rows wrong: %+v",got)}
 }
 if _,hit,err:=s.ReadPage(ctx,sibling,"page",0,200);err!=nil||hit{t.Fatal("old page hit",err)}
 if err:=s.Commit(ctx,k,old,bars,&Proof{r,"old"});!errors.Is(err,ErrStale){t.Fatal("old token survived",err)}
 commit(t,s,k,bars,&Proof{r,"new"})
 if !read(t,s,k,r).Covered{t.Fatal("new observation blocked")}
}
