package persistence

import (
 "context"
 "database/sql"
)

// CompareObservedPage only revokes contradicted proof; never writes bars,
// creates series or certifies a missing minute. Each view uses its pre-wire cut.
func(s *Store) CompareObservedPage(ctx context.Context,k Series,cut RejectionCut,bars []Bar)(int,error){
 if !k.valid()||k.Adjust!="none"||cut.Source<0||cut.Sibling<0||len(bars)==0||len(bars)>1000{return 0,ErrInvalid}
 for i,b:=range bars{if !b.valid(k)||(i>0&&b.Time<=bars[i-1].Time){return 0,ErrInvalid}}
 tx,err:=s.db.BeginTx(ctx,nil);if err!=nil{return 0,err};defer tx.Rollback()
 r:=Range{bars[0].Time,bars[len(bars)-1].Time}
 revoked:=0
 for _,v:=range []struct{key Series;generation int64;commonOnly bool}{{k,cut.Source,false},{auditSibling(k),cut.Sibling,true}}{
  if v.generation==0{continue}
  current,err:=auditGeneration(ctx,tx,v.key);if err!=nil{return 0,err}
  if current!=v.generation{continue}
  changed,err:=observedConflict(ctx,tx,v.key,r,bars,v.commonOnly);if err!=nil{return 0,err}
  if !changed{continue}
  if err=revokeAuditSibling(ctx,tx,v.key,r);err!=nil{return 0,err}
  revoked++
 }
 if err=tx.Commit();err!=nil{return 0,err}
 return revoked,nil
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
