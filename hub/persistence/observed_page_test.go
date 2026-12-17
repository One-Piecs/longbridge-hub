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


// Reproduce the real 5m all/RTH offset shape: equal count and anchor,
// different calendar extent. RTH contains older rows outside the all
// view's retained Intraday envelope; they are not conflicting evidence.
func TestObservedNativePageDifferentSessionExtentPreservesManifest(t *testing.T){
 ctx:=context.Background();s,k,_,_:=fixture(t)
 k.Period="5m";k.Session="all";sibling:=auditSibling(k)
 all:=[]Bar{row(900),row(1200),row(1500),row(1800)}
 all[0].Session="Overnight";all[1].Session="Pre"
 rth:=[]Bar{row(300),row(600),row(1500),row(1800)}
 n,cut,err:=s.BeginAuditObservation(ctx,k);if err!=nil{t.Fatal(err)}
 if err=s.CommitObservedPage(ctx,k,n,cut,"all",100,all);err!=nil{t.Fatal(err)}
 n,cut,err=s.BeginAuditObservation(ctx,sibling);if err!=nil{t.Fatal(err)}
 if err=s.CommitObservedPage(ctx,sibling,n,cut,"rth",100,rth);err!=nil{t.Fatal(err)}
 for _,v:=range []struct{key Series;request string}{{k,"all"},{sibling,"rth"}}{
  if rows,hit,err:=s.ReadPage(ctx,v.key,v.request,0,200);err!=nil||!hit||len(rows)!=4{t.Fatalf("%s equal overlap lost manifest: %v %v",v.request,hit,err)}
 }
 // A genuine conflicting common row still invalidates the other view.
 rth[2].Volume++
 n,cut,err=s.BeginAuditObservation(ctx,sibling);if err!=nil{t.Fatal(err)}
 if err=s.CommitObservedPage(ctx,sibling,n,cut,"rth",200,rth);err!=nil{t.Fatal(err)}
 if _,hit,err:=s.ReadPage(ctx,k,"all",0,300);err!=nil||hit{t.Fatal("true conflict retained manifest",err)}
}

func TestObservedNativePageMissingInteriorIdentityStillRevokes(t *testing.T){
 ctx:=context.Background();s,k,_,_:=fixture(t);k.Period="5m";sibling:=auditSibling(k)
 old:=[]Bar{row(300),row(900)}
 if err:=s.CommitPage(ctx,sibling,token(t,s,sibling),"old",100,old);err!=nil{t.Fatal(err)}
 n,cut,err:=s.BeginAuditObservation(ctx,k);if err!=nil{t.Fatal(err)}
 if err=s.CommitObservedPage(ctx,k,n,cut,"new",200,[]Bar{row(300),row(600),row(900)});err!=nil{t.Fatal(err)}
 if _,hit,err:=s.ReadPage(ctx,sibling,"old",0,300);err!=nil||hit{t.Fatal("interior missing identity retained proof",err)}
}
