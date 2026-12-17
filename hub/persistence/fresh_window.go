package persistence

import(
 "context"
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
 // Preserve unrelated manifests only if this observation does not revise
 // any retained identity. A missing retained row cannot be certified.
 changed,err:=observedConflict(ctx,tx,k,r,bars,false);if err!=nil{return err}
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
  if err=invalidate(ctx,tx,k,r);err!=nil{return err}
 }
 if sibling>0{if err=reconcileAuditSibling(ctx,tx,k,r,bars);err!=nil{return err}}
 if _,err=tx.ExecContext(ctx,"INSERT INTO candle_pages ("+key+",request_key,verified_at,identities) VALUES(?,?,?,?,?,?,?,?) ON CONFLICT DO UPDATE SET verified_at=excluded.verified_at,identities=excluded.identities",append(k.args(),LatestObservedWindow,verified,string(raw))...);err!=nil{return err}
 if _,err=tx.ExecContext(ctx,"DELETE FROM candle_pages WHERE "+where+" AND request_key NOT IN (SELECT request_key FROM candle_pages WHERE "+where+" ORDER BY verified_at DESC,request_key LIMIT 32)",append(k.args(),k.args()...)...);err!=nil{return err}
 return tx.Commit()
}
