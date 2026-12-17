package persistence

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
)

type pageIdentity struct { Time int64; Session string }

func dropPages(ctx context.Context,tx *sql.Tx,k Series) error {
	_,err:=tx.ExecContext(ctx,"DELETE FROM candle_pages WHERE "+where,k.args()...)
	return err
}

// CommitPage records exactly one full historical offset response. It does not
// assert continuous time coverage, or infer any other cursor's result.
func(s *Store) CommitPage(ctx context.Context,k Series,token int64,request string,verified int64,bars []Bar) error {
 return s.commitPage(ctx,k,token,request,verified,bars,nil)
}

func(s *Store) CommitObservedPage(ctx context.Context,k Series,token,siblingGeneration int64,request string,verified int64,bars []Bar) error {
 if k.Adjust!="none"||siblingGeneration<0{return ErrInvalid}
 return s.commitPage(ctx,k,token,request,verified,bars,&siblingGeneration)
}

func(s *Store) commitPage(ctx context.Context,k Series,token int64,request string,verified int64,bars []Bar,siblingGeneration *int64) error {
	if !k.valid() || token<=0 || request=="" || verified<=0 || len(bars)==0 || len(bars)>1000{return ErrInvalid}
	ids:=make([]pageIdentity,len(bars))
	for i,b:=range bars{
		if !b.valid(k) || (i>0 && b.Time<=bars[i-1].Time){return ErrInvalid}
		ids[i]=pageIdentity{b.Time,b.Session}
	}
	raw,err:=json.Marshal(ids)
	if err!=nil{return err}
	tx,err:=s.db.BeginTx(ctx,nil)
	if err!=nil{return err}
	defer tx.Rollback()
	var current int64
	err=tx.QueryRowContext(ctx,"SELECT generation FROM series_state WHERE "+where,k.args()...).Scan(&current)
	if errors.Is(err,sql.ErrNoRows){return ErrStale}
	if err!=nil{return err}
	if current!=token{return ErrStale}
	if siblingGeneration!=nil{if err=checkAuditSibling(ctx,tx,k,*siblingGeneration);err!=nil{return err}}
	if _,err=advance(ctx,tx,k);err!=nil{return err}
	// Keep other manifests only if the incoming rows are unchanged. New
	// observations may reveal previously omitted identities, so invalidate
	// all same-series manifests when inserting or revising even one row.
	changed:=false
	for _,b:=range bars{
		var old Bar
		err=tx.QueryRowContext(ctx,"SELECT open,high,low,close,volume,turnover FROM candle_bars WHERE "+where+" AND bar_time=? AND trade_session=?",append(k.args(),b.Time,b.Session)...).Scan(&old.Open,&old.High,&old.Low,&old.Close,&old.Volume,&old.Turnover)
		if err!=nil && !errors.Is(err,sql.ErrNoRows){return err}
		if err!=nil || !equalPageValue(old,b){changed=true}
		if err=upsert(ctx,tx,k,b);err!=nil{return err}
	}
	// A page can omit an existing identity even when all returned rows
	// are byte-identical. Do not preserve incompatible dense coverage.
	r:=Range{bars[0].Time,bars[len(bars)-1].Time}
	var retained int
	if err=tx.QueryRowContext(ctx,"SELECT count(*) FROM candle_bars WHERE "+where+" AND bar_time BETWEEN ? AND ?",append(k.args(),r.From,r.To)...).Scan(&retained);err!=nil{return err}
	if changed||retained!=len(bars){
		if err=dropPages(ctx,tx,k);err!=nil{return err}
	}
	// The page path does not certify dense cadence, even if the stored
	// values agree. Revoke overlapping dense proof, retain disjoint proof.
	if err=invalidate(ctx,tx,k,r);err!=nil{return err}
	// Bound manifests per series. Rows are shared, not duplicated.
	if _,err=tx.ExecContext(ctx,"INSERT INTO candle_pages ("+key+",request_key,verified_at,identities) VALUES(?,?,?,?,?,?,?,?) ON CONFLICT DO UPDATE SET verified_at=excluded.verified_at,identities=excluded.identities",append(k.args(),request,verified,string(raw))...);err!=nil{return err}
	if _,err=tx.ExecContext(ctx,"DELETE FROM candle_pages WHERE "+where+" AND request_key NOT IN (SELECT request_key FROM candle_pages WHERE "+where+" ORDER BY verified_at DESC,request_key LIMIT 32)",append(k.args(),k.args()...)...);err!=nil{return err}
	if siblingGeneration!=nil&&*siblingGeneration>0{
		if err=reconcileAuditSibling(ctx,tx,k,r,bars);err!=nil{return err}
	}
	return tx.Commit()
}

func equalPageValue(a,b Bar)bool{
	if a.Open!=b.Open || a.High!=b.High || a.Low!=b.Low || a.Close!=b.Close || a.Volume!=b.Volume{return false}
	if a.Turnover==nil || b.Turnover==nil{return a.Turnover==nil && b.Turnover==nil}
	return *a.Turnover==*b.Turnover
}

func(s *Store) ReadPage(ctx context.Context,k Series,request string,notBefore,now int64)([]Bar,bool,error){
 rows,_,ok,err:=s.ReadPageWithAge(ctx,k,request,notBefore,now)
 return rows,ok,err
}

// ReadPageWithAge keeps the evidence timestamp in the same SQLite snapshot
// as the verified identities and values. Never sample age separately.
func(s *Store) ReadPageWithAge(ctx context.Context,k Series,request string,notBefore,now int64)([]Bar,int64,bool,error){
 if !k.valid()||request==""{return nil,0,false,ErrInvalid}
 tx,err:=s.db.BeginTx(ctx,nil);if err!=nil{return nil,0,false,err};defer tx.Rollback()
 rows,verified,ok,err:=readPageTx(ctx,tx,k,request,notBefore,now)
 if err!=nil||!ok{return nil,0,false,err}
 if err=tx.Commit();err!=nil{return nil,0,false,err}
 return rows,verified,true,nil
}

func readPageTx(ctx context.Context,tx *sql.Tx,k Series,request string,notBefore,now int64)([]Bar,int64,bool,error){
 var err error
	var verified int64
	var raw string
	err=tx.QueryRowContext(ctx,"SELECT verified_at,identities FROM candle_pages WHERE "+where+" AND request_key=?",append(k.args(),request)...).Scan(&verified,&raw)
	if errors.Is(err,sql.ErrNoRows){return nil,0,false,nil}
	if err!=nil{return nil,0,false,err}
	if verified<notBefore || verified>now{return nil,0,false,nil}
	var ids []pageIdentity
	if err=json.Unmarshal([]byte(raw),&ids);err!=nil{return nil,0,false,err}
	if len(ids)==0 || len(ids)>1000{return nil,0,false,ErrInvalid}
	// Read the complete bounded time envelope once. A new identity within
	// the envelope invalidates replay instead of being silently ignored.
	rows,err:=tx.QueryContext(ctx,"SELECT bar_time,trade_session,open,high,low,close,volume,turnover,revision FROM candle_bars WHERE "+where+" AND bar_time BETWEEN ? AND ? ORDER BY bar_time,trade_session",append(k.args(),ids[0].Time,ids[len(ids)-1].Time)...)
	if err!=nil{return nil,0,false,err}
	defer rows.Close()
	out:=make([]Bar,0,len(ids))
	for rows.Next(){
		var b Bar
		if err=rows.Scan(&b.Time,&b.Session,&b.Open,&b.High,&b.Low,&b.Close,&b.Volume,&b.Turnover,&b.Revision);err!=nil{return nil,0,false,err}
		i:=len(out)
		if i>=len(ids) || ids[i]!=(pageIdentity{b.Time,b.Session}) || !b.valid(k){return nil,0,false,nil}
		out=append(out,b)
	}
	if err=rows.Err();err!=nil{return nil,0,false,err}
	if len(out)!=len(ids){return nil,0,false,nil}
	if err=rows.Close();err!=nil{return nil,0,false,err}
 return out,verified,true,nil
}

// RejectPage fences only the observation that returned an incompatible page.
func(s *Store) RejectPage(ctx context.Context,k Series,token int64,request string)error{
	tx,err:=s.db.BeginTx(ctx,nil)
	if err!=nil{return err}
	defer tx.Rollback()
	var current int64
	err=tx.QueryRowContext(ctx,"SELECT generation FROM series_state WHERE "+where,k.args()...).Scan(&current)
	if errors.Is(err,sql.ErrNoRows){return ErrStale}
	if err!=nil{return err}
	if current!=token{return ErrStale}
	if _,err=advance(ctx,tx,k);err!=nil{return err}
	// A sparse/short response may contradict other manifests too.
	if err=dropPages(ctx,tx,k);err!=nil{return err}
	if _,err=tx.ExecContext(ctx,"DELETE FROM candle_coverage WHERE "+where,k.args()...);err!=nil{return err}
	return tx.Commit()
}
