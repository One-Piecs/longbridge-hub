package persistence

import (
 "context"
 "testing"
)

func TestRejectedPageCutPreservesNewerSiblingAndOtherAccount(t *testing.T){
 ctx:=context.Background();s,k,r,_:=fixture(t)
 sibling:=auditSibling(k);other:=k;other.Namespace="other"
 bars:=[]Bar{row(60),row(120),row(180)}
 for _,v:=range []Series{k,sibling,other}{commit(t,s,v,bars,&Proof{r,"dense-v1:100"})}
 cut,err:=s.CaptureRejectionCut(ctx,k);if err!=nil{t.Fatal(err)}
 // A later observation of the sibling must not be revoked by this error.
 commit(t,s,sibling,bars,&Proof{r,"dense-v1:200"})
 n,err:=s.RevokeRejectedPage(ctx,k,cut)
 if err!=nil||n!=1{t.Fatal(n,err)}
 if v:=read(t,s,k,r);v.Covered||len(v.Bars)!=3{t.Fatal("source proof or rows wrong")}
 if !read(t,s,sibling,r).Covered||!read(t,s,other,r).Covered{t.Fatal("newer or unrelated proof lost")}
 n,err=s.RevokeRejectedPage(ctx,k,cut);if err!=nil||n!=0{t.Fatal("cut replay",n,err)}
}
func TestRejectedPageDropsManifestWithoutDeletingBars(t *testing.T){
 ctx:=context.Background();s,k,r,_:=fixture(t)
 bars:=[]Bar{row(60),row(120),row(180)}
 if err:=s.CommitPage(ctx,k,token(t,s,k),"manifest",100,bars);err!=nil{t.Fatal(err)}
 cut,err:=s.CaptureRejectionCut(ctx,k);if err!=nil{t.Fatal(err)}
 if n,err:=s.RevokeRejectedPage(ctx,k,cut);err!=nil||n!=1{t.Fatal(n,err)}
 if _,hit,err:=s.ReadPage(ctx,k,"manifest",0,200);err!=nil||hit{t.Fatal("manifest remained",err)}
 if len(read(t,s,k,r).Bars)!=3{t.Fatal("rows deleted")}
}
