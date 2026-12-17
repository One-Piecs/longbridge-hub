package persistence

import (
 "context"
 "database/sql"
 "errors"
)

func auditSibling(k Series) Series {
 if k.Session=="all"{k.Session="intraday"}else{k.Session="all"}
 return k
}
func auditGeneration(ctx context.Context,tx *sql.Tx,k Series)(int64,error){
 var n int64
 err:=tx.QueryRowContext(ctx,"SELECT generation FROM series_state WHERE "+where,k.args()...).Scan(&n)
 if errors.Is(err,sql.ErrNoRows){return 0,nil}
 return n,err
}

// Reserve the source generation and snapshot the other view in one transaction.
// No sibling state is created merely because an audit is scheduled.
func(s *Store) BeginAuditObservation(ctx context.Context,k Series)(int64,int64,error){
 if !k.valid()||k.Adjust!="none"{return 0,0,ErrInvalid}
 tx,err:=s.db.BeginTx(ctx,nil);if err!=nil{return 0,0,err};defer tx.Rollback()
 sibling,err:=auditGeneration(ctx,tx,auditSibling(k));if err!=nil{return 0,0,err}
 n,err:=advance(ctx,tx,k);if err!=nil{return 0,0,err}
 if err=tx.Commit();err!=nil{return 0,0,err}
 return n,sibling,nil
}

func checkAuditSibling(ctx context.Context,tx *sql.Tx,k Series,generation int64)error{
 n,err:=auditGeneration(ctx,tx,auditSibling(k))
 if err!=nil{return err}
 if n!=generation{return ErrStale}
 return nil
}

func revokeAuditSibling(ctx context.Context,tx *sql.Tx,k Series,r Range)error{
 if _,err:=advance(ctx,tx,k);err!=nil{return err}
 if err:=dropPages(ctx,tx,k);err!=nil{return err}
 return replaceProofRange(ctx,tx,k,r)
}

// Compare only the equivalent observed raw identities. No all-session
// data is promoted to RTH proof or vice versa. Unchanged sibling proof
// survives; conflicting/omitted rows revoke overlapping proof and manifests.
// Even a matching sibling is fenced against responses started before the
// audit committed. The sibling generation check happens before source writes.
func reconcileAuditSibling(ctx context.Context,tx *sql.Tx,source Series,r Range,bars []Bar)error{
 k:=auditSibling(source)
 // An intraday-only audit says nothing about other sessions in the all view.
 expected:=make(map[pageIdentity]Bar,len(bars))
 for _,b:=range bars{if b.Session=="Intraday"{expected[pageIdentity{b.Time,b.Session}]=b}}
 rows,err:=tx.QueryContext(ctx,"SELECT bar_time,trade_session,open,high,low,close,volume,turnover FROM candle_bars WHERE "+where+" AND bar_time BETWEEN ? AND ? AND trade_session='Intraday'",append(k.args(),r.From,r.To)...)
 if err!=nil{return err}
 changed:=false
 for rows.Next(){
  var b Bar
  if err=rows.Scan(&b.Time,&b.Session,&b.Open,&b.High,&b.Low,&b.Close,&b.Volume,&b.Turnover);err!=nil{rows.Close();return err}
  id:=pageIdentity{b.Time,b.Session}
  want,ok:=expected[id]
  if !ok||!equalPageValue(want,b){changed=true}
  delete(expected,id)
 }
 err=rows.Err();rows.Close();if err!=nil{return err}
 if changed||len(expected)>0{return revokeAuditSibling(ctx,tx,k,r)}
 _,err=advance(ctx,tx,k)
 return err
}


// RejectionCut snapshots existing generations without creating a series or
// fencing a valid audit. Zero means that view did not exist at the cut.
type RejectionCut struct{ Source, Sibling int64 }

func(s *Store) CaptureRejectionCut(ctx context.Context,k Series)(RejectionCut,error){
 if !k.valid()||k.Adjust!="none"{return RejectionCut{},ErrInvalid}
 tx,err:=s.db.BeginTx(ctx,nil);if err!=nil{return RejectionCut{},err};defer tx.Rollback()
 source,err:=auditGeneration(ctx,tx,k);if err!=nil{return RejectionCut{},err}
 sibling,err:=auditGeneration(ctx,tx,auditSibling(k));if err!=nil{return RejectionCut{},err}
 return RejectionCut{source,sibling},tx.Commit()
}

// RevokeRejectedPage is deliberately series-wide: a malformed vendor page
// may have no trustworthy bounds. Each view is fenced independently. A newer
// observation must not lose its proofs because of an older failed request.
func(s *Store) RevokeRejectedPage(ctx context.Context,k Series,cut RejectionCut)(int,error){
 if !k.valid()||k.Adjust!="none"||cut.Source<0||cut.Sibling<0{return 0,ErrInvalid}
 tx,err:=s.db.BeginTx(ctx,nil);if err!=nil{return 0,err};defer tx.Rollback()
 revoked:=0
 for _,v:=range []struct{key Series; generation int64}{{k,cut.Source},{auditSibling(k),cut.Sibling}}{
  if v.generation==0{continue}
  current,err:=auditGeneration(ctx,tx,v.key);if err!=nil{return 0,err}
  if current!=v.generation{continue}
  if _,err=advance(ctx,tx,v.key);err!=nil{return 0,err}
  if err=dropPages(ctx,tx,v.key);err!=nil{return 0,err}
  if _,err=tx.ExecContext(ctx,"DELETE FROM candle_coverage WHERE "+where,v.key.args()...);err!=nil{return 0,err}
  revoked++
 }
 if err=tx.Commit();err!=nil{return 0,err}
 return revoked,nil
}
