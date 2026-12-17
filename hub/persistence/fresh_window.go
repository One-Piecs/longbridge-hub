package persistence

import(
 "context"
 "database/sql"
 "encoding/json"
)

// LatestObservedWindow is a private manifest key, NOT an offset-cursor
// contract. Its identities came from one actual latest vendor page. It
// never certifies empty intervals, currentness or an arbitrary history query.
const LatestObservedWindow="latest-observed-window/v1"

// CommitFreshWindow consumes a positive pre-wire reservation and checks the
// sibling generation in the same transaction. A dense proof is optional;
// across closures/session transitions only the exact window is recorded.
func(s *Store) CommitFreshWindow(ctx context.Context,k Series,token,sibling int64,bars []Bar,verified int64,dense *Proof)error{
 return s.commitWindow(ctx,k,token,sibling,bars,verified,dense,nil,0)
}

// CommitMergedWindow advances a previously observed record window without
// renewing its evidence timestamp. Only the actual closed vendor tail may
// be used for sibling comparisons. It never creates a dense time proof.
func(s *Store) CommitMergedWindow(ctx context.Context,k Series,token,sibling int64,bars,tail []Bar,verified,now int64)error{
 if len(tail)<2||len(tail)>=len(bars)||verified>now{return ErrInvalid}
 return s.commitWindow(ctx,k,token,sibling,bars,verified,nil,tail,now)
}

func(s *Store) commitWindow(ctx context.Context,k Series,token,sibling int64,bars []Bar,verified int64,dense *Proof,tail []Bar,now int64)error{
 if !k.valid()||k.Adjust!="none"||token<=0||sibling<0||verified<=0||len(bars)==0||len(bars)>1000{return ErrInvalid}
 ids:=make([]pageIdentity,len(bars))
 step:=densePeriodSeconds(k.Period)
 for i,b:=range bars{
  if !b.valid(k)||(i>0&&b.Time<=bars[i-1].Time){return ErrInvalid}
  if dense!=nil&&(step<=0||b.Session!=bars[0].Session||(i>0&&b.Time-bars[i-1].Time!=step)){return ErrInvalid}
  ids[i]=pageIdentity{b.Time,b.Session}
 }
 r:=Range{bars[0].Time,bars[len(bars)-1].Time}
 if dense!=nil&&(dense.Range!=r||dense.Evidence==""){return ErrInvalid}
 raw,err:=json.Marshal(ids);if err!=nil{return err}
 tx,err:=s.db.BeginTx(ctx,nil);if err!=nil{return err};defer tx.Rollback()
 current,err:=auditGeneration(ctx,tx,k);if err!=nil{return err}
 if current!=token{return ErrStale}
 if err=checkAuditSibling(ctx,tx,k,sibling);err!=nil{return err}
 observed:=bars
 if tail!=nil{
  if err=validateMergedWindow(ctx,tx,k,bars,tail,verified,now);err!=nil{return err}
  observed=tail
 }
 observedRange:=Range{observed[0].Time,observed[len(observed)-1].Time}
 // Preserve unrelated manifests only if this observation does not revise
 // any retained identity. A missing retained row cannot be certified.
 changed,err:=observedConflict(ctx,tx,k,observedRange,observed,false);if err!=nil{return err}
 if _,err=advance(ctx,tx,k);err!=nil{return err}
 if changed{if err=dropPages(ctx,tx,k);err!=nil{return err}}
 if err=upsertBatch(ctx,tx,k,bars);err!=nil{return err}
 var count int
 if err=tx.QueryRowContext(ctx,"SELECT count(*) FROM candle_bars WHERE "+where+" AND bar_time BETWEEN ? AND ?",append(k.args(),r.From,r.To)...).Scan(&count);err!=nil{return err}
 if count!=len(bars){return ErrCoverage}
 if dense!=nil{
  if err=replaceProofRange(ctx,tx,k,r);err!=nil{return err}
  if _,err=tx.ExecContext(ctx,"INSERT INTO candle_coverage ("+key+",start_time,end_time,evidence) VALUES (?,?,?,?,?,?,?,?)",append(k.args(),r.From,r.To,dense.Evidence)...);err!=nil{return err}
 }else{
  // Exact observed record order is not a dense time-range proof.
  if err=invalidate(ctx,tx,k,observedRange);err!=nil{return err}
 }
 if sibling>0{if err=reconcileAuditSibling(ctx,tx,k,observedRange,observed);err!=nil{return err}}
 if _,err=tx.ExecContext(ctx,"INSERT INTO candle_pages ("+key+",request_key,verified_at,identities) VALUES(?,?,?,?,?,?,?,?) ON CONFLICT DO UPDATE SET verified_at=excluded.verified_at,identities=excluded.identities",append(k.args(),LatestObservedWindow,verified,string(raw))...);err!=nil{return err}
 if _,err=tx.ExecContext(ctx,"DELETE FROM candle_pages WHERE "+where+" AND request_key NOT IN (SELECT request_key FROM candle_pages WHERE "+where+" ORDER BY verified_at DESC,request_key LIMIT 32)",append(k.args(),k.args()...)...);err!=nil{return err}
 return tx.Commit()
}


// Reconstruct the candidate inside the same transaction, from the original
// manifest (exact old age) plus actual closed wire rows. The derived result
// must be a suffix of that reconstruction. This is deliberately stricter
// than trusting a caller-provided prefix or a freshly sampled generation.
func validateMergedWindow(ctx context.Context,tx *sql.Tx,k Series,bars,tail []Bar,verified,now int64)error{
 old,age,ok,err:=readPageTx(ctx,tx,k,LatestObservedWindow,verified,now)
 if err!=nil{return err}
 if !ok||age!=verified||len(old)<2{return ErrStale}
 for i,b:=range tail{if !b.valid(k)||(i>0&&b.Time<=tail[i-1].Time){return ErrInvalid}}
 first:=-1
 for i,b:=range old{if b.Time==tail[0].Time{first=i;break}}
 if first<=0{return ErrCoverage}
 overlap:=len(old)-first
 if overlap<2||overlap>len(tail){return ErrCoverage}
 same:=func(a,b Bar)bool{return a.Time==b.Time&&a.Session==b.Session&&equalPageValue(a,b)}
 for i:=0;i<overlap;i++{if !same(old[first+i],tail[i]){return ErrCoverage}}
 joined:=append(append([]Bar{},old[:first]...),tail...)
 if len(joined)<len(bars){return ErrCoverage}
 joined=joined[len(joined)-len(bars):]
 for i,b:=range bars{if !same(b,joined[i]){return ErrCoverage}}
 return nil
}
