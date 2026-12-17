package persistence

import (
 "context"
 "database/sql"
)

// CompareObservedPage only revokes contradicted proof; never writes bars,
// creates series or certifies a missing minute. Each view uses its pre-wire cut.
func(s *Store) CompareObservedPage(ctx context.Context,k Series,cut RejectionCut,bars []Bar)(int,error){
 revoked,_,_,err:=s.compareObservedPage(ctx,k,cut,bars,false)
 return revoked,err
}

// CompareObservedPageForWrite returns a continuation only if BOTH original
// generations still match before comparison. The continuation incorporates
// only this transaction's own revocations, never an independently sampled
// later generation. No bars or proofs are created here. A stale observation
// can still revoke a contradicted unchanged view, but cannot obtain a write cut.
func(s *Store) CompareObservedPageForWrite(ctx context.Context,k Series,cut RejectionCut,bars []Bar)(int,RejectionCut,bool,error){
 if cut.Source<=0{return 0,RejectionCut{},false,ErrInvalid}
 return s.compareObservedPage(ctx,k,cut,bars,true)
}

func(s *Store) compareObservedPage(ctx context.Context,k Series,cut RejectionCut,bars []Bar,continuation bool)(int,RejectionCut,bool,error){
 if !k.valid()||k.Adjust!="none"||cut.Source<0||cut.Sibling<0||len(bars)==0||len(bars)>1000{return 0,RejectionCut{},false,ErrInvalid}
 for i,b:=range bars{if !b.valid(k)||(i>0&&b.Time<=bars[i-1].Time){return 0,RejectionCut{},false,ErrInvalid}}
 tx,err:=s.db.BeginTx(ctx,nil);if err!=nil{return 0,RejectionCut{},false,err};defer tx.Rollback()
 next:=cut
 eligible:=continuation
 if continuation{
  source,err:=auditGeneration(ctx,tx,k);if err!=nil{return 0,RejectionCut{},false,err}
  sibling,err:=auditGeneration(ctx,tx,auditSibling(k));if err!=nil{return 0,RejectionCut{},false,err}
  eligible=source==cut.Source&&sibling==cut.Sibling
 }
 r:=Range{bars[0].Time,bars[len(bars)-1].Time}
 revoked:=0
 for _,v:=range []struct{key Series;generation int64;commonOnly bool}{{k,cut.Source,false},{auditSibling(k),cut.Sibling,true}}{
  if v.generation==0{continue}
  current,err:=auditGeneration(ctx,tx,v.key);if err!=nil{return 0,RejectionCut{},false,err}
  if current!=v.generation{continue}
  changed,err:=observedConflict(ctx,tx,v.key,r,bars,v.commonOnly);if err!=nil{return 0,RejectionCut{},false,err}
  if !changed{continue}
  if err=revokeAuditSibling(ctx,tx,v.key,r);err!=nil{return 0,RejectionCut{},false,err}
  if v.commonOnly{next.Sibling++}else{next.Source++}
  revoked++
 }
 if err=tx.Commit();err!=nil{return 0,RejectionCut{},false,err}
 if !eligible{return revoked,RejectionCut{},false,nil}
 return revoked,next,true,nil
}

func observedConflict(ctx context.Context,tx *sql.Tx,k Series,r Range,bars []Bar,commonOnly bool)(bool,error){
 expected:=make(map[pageIdentity]Bar,len(bars))
 for _,b:=range bars{if !commonOnly||b.Session=="Intraday"{expected[pageIdentity{b.Time,b.Session}]=b}}
 filter:=""
 if commonOnly{filter=" AND trade_session='Intraday'"}
 // Bounds are retained row identity bounds, not proof. They are used only
 // to detect newly observed identities inside an existing cached envelope.
 var lo,hi sql.NullInt64
 if err:=tx.QueryRowContext(ctx,"SELECT min(bar_time),max(bar_time) FROM candle_bars WHERE "+where+filter,k.args()...).Scan(&lo,&hi);err!=nil{return false,err}
 rows,err:=tx.QueryContext(ctx,"SELECT bar_time,trade_session,open,high,low,close,volume,turnover FROM candle_bars WHERE "+where+" AND bar_time BETWEEN ? AND ?"+filter,append(k.args(),r.From,r.To)...)
 if err!=nil{return false,err}
 changed:=false
 for rows.Next(){
  var b Bar
  if err=rows.Scan(&b.Time,&b.Session,&b.Open,&b.High,&b.Low,&b.Close,&b.Volume,&b.Turnover);err!=nil{rows.Close();return false,err}
  id:=pageIdentity{b.Time,b.Session};want,ok:=expected[id]
  if !ok||!equalPageValue(want,b){changed=true}
  delete(expected,id)
 }
 err=rows.Err();rows.Close();if err!=nil{return false,err}
 for id:=range expected{if lo.Valid&&hi.Valid&&id.Time>=lo.Int64&&id.Time<=hi.Int64{changed=true}}
 return changed,nil
}
