package persistence

import(
 "context"
 "errors"
 "testing"
)

func TestMergedWindowPreservesAgeAndRequiresExactOriginal(t *testing.T){
 ctx:=context.Background();s,k,_,_:=fixture(t)
 old:=[]Bar{row(60),row(120),row(600),row(660),row(720)}
 old[2].Session="Pre";old[3].Session="Pre";old[4].Session="Pre"
 n,sib,err:=s.BeginAuditObservation(ctx,k);if err!=nil{t.Fatal(err)}
 if err=s.CommitFreshWindow(ctx,k,n,sib,old,1000,nil);err!=nil{t.Fatal(err)}
 tail:=append(append([]Bar{},old[3:]...),row(780),row(840))
 merged:=[]Bar{old[2],tail[0],tail[1],tail[2],tail[3]}
 n,sib,err=s.BeginAuditObservation(ctx,k);if err!=nil{t.Fatal(err)}
 // A forged retained prefix, even with exact matching tail, cannot be
 // committed. A supplied new evidence age is also inadmissible.
 bad:=append([]Bar{},merged...);bad[0].Close=12
 if err=s.CommitMergedWindow(ctx,k,n,sib,bad,tail,1000,1010);!errors.Is(err,ErrCoverage){t.Fatal("forged prefix",err)}
 if err=s.CommitMergedWindow(ctx,k,n,sib,merged,tail,1010,1010);!errors.Is(err,ErrStale){t.Fatal("refreshed age",err)}
 if err=s.CommitMergedWindow(ctx,k,n,sib,merged,tail,1000,1010);err!=nil{t.Fatal(err)}
 got,age,ok,err:=s.ReadPageWithAge(ctx,k,LatestObservedWindow,900,1010)
 if err!=nil||!ok||age!=1000||len(got)!=5||got[0].Time!=600||got[4].Time!=840{t.Fatal("rolled window",age,ok,err,got)}
 if v:=read(t,s,k,Range{600,840});v.Covered{t.Fatal("derived dense proof")}
 if _,_,ok,err=s.ReadPageWithAge(ctx,k,LatestObservedWindow,1001,1020);err!=nil||ok{t.Fatal("extended age",ok,err)}
 if err=s.CommitMergedWindow(ctx,k,n,sib,merged,tail,1000,1010);!errors.Is(err,ErrStale){t.Fatal("replayed token",err)}
}

func TestMergedWindowDirtyAndSiblingFence(t *testing.T){
 ctx:=context.Background();s,k,_,_:=fixture(t)
 old:=[]Bar{row(60),row(120),row(180),row(240)}
 n,sib,err:=s.BeginAuditObservation(ctx,k);if err!=nil{t.Fatal(err)}
 if err=s.CommitFreshWindow(ctx,k,n,sib,old,1000,nil);err!=nil{t.Fatal(err)}
 tail:=[]Bar{old[2],old[3],row(300)}
 merged:=[]Bar{old[1],tail[0],tail[1],tail[2]}
 n,sib,err=s.BeginAuditObservation(ctx,k);if err!=nil{t.Fatal(err)}
 sibling:=auditSibling(k)
 commit(t,s,sibling,[]Bar{row(180)},&Proof{Range{180,180},"dense-v1:1001"})
 if err=s.CommitMergedWindow(ctx,k,n,sib,merged,tail,1000,1010);!errors.Is(err,ErrStale){t.Fatal("sibling fence",err)}
 n,sib,err=s.BeginAuditObservation(ctx,k);if err!=nil{t.Fatal(err)}
 if err=s.MarkDirty(ctx,k,Range{120,120});err!=nil{t.Fatal(err)}
 if err=s.CommitMergedWindow(ctx,k,n,sib,merged,tail,1000,1010);!errors.Is(err,ErrStale){t.Fatal("dirty fence",err)}
}
