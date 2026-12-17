package persistence

import(
 "context"
 "errors"
 "testing"
)

func TestFreshObservedWindowAcrossSessionsAndRestart(t *testing.T){
 ctx:=context.Background()
 s,k,_,path:=fixture(t)
 k.Period="5m"
 bars:=[]Bar{row(300),row(600),row(86400),row(86700)}
 bars[2].Session="Pre";bars[3].Session="Pre"
 n,sibling,err:=s.BeginAuditObservation(ctx,k);if err!=nil{t.Fatal(err)}
 if err=s.CommitFreshWindow(ctx,k,n,sibling,bars,100000,nil);err!=nil{t.Fatal("commit",err)}
 if err=s.CommitFreshWindow(ctx,k,n,sibling,bars,100000,nil);!errors.Is(err,ErrStale){t.Fatal("replayed cut",err)}
 got:=read(t,s,k,Range{300,86700})
 if got.Covered||len(got.Bars)!=4{t.Fatal("invented dense proof",got)}
 if err=s.Close();err!=nil{t.Fatal(err)}
 s,err=Open(ctx,path);if err!=nil{t.Fatal(err)};defer s.Close()
 cached,hit,err:=s.ReadPage(ctx,k,LatestObservedWindow,99999,100001)
 if err!=nil||!hit||len(cached)!=4||cached[2].Session!="Pre"{t.Fatal("restart",hit,err)}
 if _,hit,err=s.ReadPage(ctx,k,LatestObservedWindow,100001,100002);err!=nil||hit{t.Fatal("expired manifest",err)}
 n,sibling,err=s.BeginAuditObservation(ctx,k);if err!=nil{t.Fatal(err)}
 if err=s.MarkDirty(ctx,k,Range{600,600});err!=nil{t.Fatal(err)}
 if err=s.CommitFreshWindow(ctx,k,n,sibling,bars,100001,nil);!errors.Is(err,ErrStale){t.Fatal("dirty cut accepted",err)}
 if _,hit,err=s.ReadPage(ctx,k,LatestObservedWindow,99999,100002);err!=nil||hit{t.Fatal("dirty manifest survived",err)}
}

func TestFreshObservedWindowSiblingAndDenseProof(t *testing.T){
 ctx:=context.Background();s,k,r,_:=fixture(t)
 bars:=[]Bar{row(60),row(120),row(180)}
 sib:=auditSibling(k)
 commit(t,s,sib,bars,&Proof{r,"dense-v1:100"})
 n,sibling,err:=s.BeginAuditObservation(ctx,k);if err!=nil{t.Fatal(err)}
 bars[1].Close=12
 proof:=&Proof{r,"dense-v1:101"}
 if err=s.CommitFreshWindow(ctx,k,n,sibling,bars,101,proof);err!=nil{t.Fatal(err)}
 if v:=read(t,s,k,r);!v.Covered||v.Bars[1].Close!=12{t.Fatal("source proof",v)}
 if v:=read(t,s,sib,r);v.Covered||v.Bars[1].Close!=11{t.Fatal("sibling mutation or stale proof",v)}
}


func TestFreshWindowCompareContinuationRepairsBothViews(t *testing.T){
 ctx:=context.Background();s,k,r,_:=fixture(t)
 bars:=[]Bar{row(60),row(120),row(180)}
 old:=&Proof{r,"dense-v1:100"}
 commit(t,s,k,bars,old)
 sib:=auditSibling(k)
 commit(t,s,sib,bars,old)
 n,other,err:=s.BeginAuditObservation(ctx,k);if err!=nil{t.Fatal(err)}
 original:=RejectionCut{n,other}
 bars[1].Close=12
 revoked,next,ok,err:=s.CompareObservedPageForWrite(ctx,k,original,bars)
 if err!=nil||!ok||revoked!=2||next.Source!=n+1||next.Sibling!=other+1{t.Fatal("continuation",revoked,next,ok,err)}
 for _,view:=range []Series{k,sib}{
  got:=read(t,s,view,r)
  if got.Covered||got.Bars[1].Close!=11{t.Fatal("contradicted proof survived or compare wrote rows",got)}
 }
 if err=s.CommitFreshWindow(ctx,k,original.Source,original.Sibling,bars,101,&Proof{r,"dense-v1:101"});!errors.Is(err,ErrStale){t.Fatal("old cut accepted",err)}
 if err=s.CommitFreshWindow(ctx,k,next.Source,next.Sibling,bars,101,&Proof{r,"dense-v1:101"});err!=nil{t.Fatal("continuation failed",err)}
 if got:=read(t,s,k,r);!got.Covered||got.Bars[1].Close!=12{t.Fatal("revision not repaired",got)}
 if got:=read(t,s,sib,r);got.Covered||got.Bars[1].Close!=11{t.Fatal("sibling proof invented",got)}
}

func TestFreshWindowContinuationNeverAdoptsCompetingGeneration(t *testing.T){
 for _,which:=range []string{"source-before","sibling-before","source-after","sibling-after"}{
  t.Run(which,func(t *testing.T){
   ctx:=context.Background();s,k,r,_:=fixture(t);sib:=auditSibling(k)
   bars:=[]Bar{row(60),row(120),row(180)}
   commit(t,s,k,bars,&Proof{r,"dense-v1:100"})
   commit(t,s,sib,bars,&Proof{r,"dense-v1:100"})
   n,other,err:=s.BeginAuditObservation(ctx,k);if err!=nil{t.Fatal(err)}
   target:=k;if which=="sibling-before"||which=="sibling-after"{target=sib}
   before:=which=="source-before"||which=="sibling-before"
   newer:=[]Bar{row(60),row(120),row(180)};newer[1].Close=10
   if before{commit(t,s,target,newer,&Proof{r,"dense-v1:102"})}
   bars[1].Close=12
   _,next,ok,err:=s.CompareObservedPageForWrite(ctx,k,RejectionCut{n,other},bars)
   if err!=nil||ok==before{t.Fatal("unexpected continuation",ok,err)}
   if !before{
    commit(t,s,target,newer,&Proof{r,"dense-v1:102"})
    if err=s.CommitFreshWindow(ctx,k,next.Source,next.Sibling,bars,101,&Proof{r,"dense-v1:101"});!errors.Is(err,ErrStale){t.Fatal("late worker accepted",err)}
   }
   if got:=read(t,s,target,r);!got.Covered||got.Bars[1].Close!=10{t.Fatal("newer proof mutated",got)}
  })
 }
}
