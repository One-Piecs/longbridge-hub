package persistence

import (
	"context"
	"fmt"
	"os"
)

type Usage struct {
	AllocatedBytes int64
	UsedBytes int64
	WALBytes int64
}

// ConfigureLimit applies to the main SQLite file, not the total filesystem
// footprint. WAL is checkpointed separately and can transiently grow.
func(s *Store) ConfigureLimit(ctx context.Context,hardBytes int64) error {
	if hardBytes<=0{return ErrInvalid}
	var size,count int64
	if err:=s.db.QueryRowContext(ctx,"PRAGMA page_size").Scan(&size);err!=nil{return err}
	if err:=s.db.QueryRowContext(ctx,"PRAGMA page_count").Scan(&count);err!=nil{return err}
	pages:=hardBytes/size
	if pages<count || pages<16{return fmt.Errorf("existing candle cache exceeds configured main database limit")}
	var actual int64
	if err:=s.db.QueryRowContext(ctx,fmt.Sprintf("PRAGMA max_page_count=%d",pages)).Scan(&actual);err!=nil{return err}
	if actual!=pages{return fmt.Errorf("cannot apply candle cache page cap")}
	if _,err:=s.db.ExecContext(ctx,"PRAGMA wal_autocheckpoint=256; PRAGMA journal_size_limit=4194304; CREATE INDEX IF NOT EXISTS candle_bars_time ON candle_bars(bar_time)");err!=nil{return err}
	return nil
}

func(s *Store) Usage(ctx context.Context)(Usage,error){
	var size,count,free int64
	// One statement ensures page and freelist counts belong to one snapshot.
	err:=s.db.QueryRowContext(ctx,"SELECT (SELECT page_size FROM pragma_page_size),(SELECT page_count FROM pragma_page_count),(SELECT freelist_count FROM pragma_freelist_count)").Scan(&size,&count,&free)
	if err!=nil{return Usage{},err}
	u:=Usage{AllocatedBytes:size*count,UsedBytes:size*(count-free)}
	path:=s.owner.Name()
	f,err:=os.Stat(path[:len(path)-len(".lock")]+"-wal")
	if err==nil{u.WALBytes=f.Size()}else if !os.IsNotExist(err){return Usage{},err}
	return u,nil
}

// PruneOldest evicts at most limit rows, globally oldest first. A positive
// cutoff only admits older rows. Zero cutoff means capacity-pressure eviction.
// Delete rows, their intersecting proof and advance affected fences atomically.
func(s *Store) PruneOldest(ctx context.Context,cutoff int64,limit int)(int,error){
	if cutoff<0 || limit<1 || limit>4096{return 0,ErrInvalid}
	tx,err:=s.db.BeginTx(ctx,nil)
	if err!=nil{return 0,err}
	defer tx.Rollback()
	if _,err=tx.ExecContext(ctx,"CREATE TEMP TABLE IF NOT EXISTS prune_batch AS SELECT "+key+",bar_time,trade_session FROM candle_bars WHERE 0; DELETE FROM prune_batch");err!=nil{return 0,err}
	if _,err=tx.ExecContext(ctx,"INSERT INTO prune_batch SELECT "+key+",bar_time,trade_session FROM candle_bars WHERE (?=0 OR bar_time<?) ORDER BY bar_time,namespace,symbol,period,adjust_mode,session_mode,trade_session LIMIT ?",cutoff,cutoff,limit);err!=nil{return 0,err}
	var n int
	if err=tx.QueryRowContext(ctx,"SELECT count(*) FROM prune_batch").Scan(&n);err!=nil{return 0,err}
	if n==0{return 0,tx.Commit()}
	const match="p.namespace=c.namespace AND p.symbol=c.symbol AND p.period=c.period AND p.adjust_mode=c.adjust_mode AND p.session_mode=c.session_mode"
	// Invalidating an entire intersecting proof is conservative and avoids
	// claiming coverage across the deleted range.
	if _,err=tx.ExecContext(ctx,"DELETE FROM candle_coverage AS c WHERE EXISTS(SELECT 1 FROM prune_batch AS p WHERE "+match+" AND p.bar_time BETWEEN c.start_time AND c.end_time)");err!=nil{return 0,err}
	if _,err=tx.ExecContext(ctx,"DELETE FROM candle_pages AS c WHERE EXISTS(SELECT 1 FROM prune_batch AS p WHERE "+match+")");err!=nil{return 0,err}
	if _,err=tx.ExecContext(ctx,"UPDATE series_state AS c SET generation=generation+1 WHERE EXISTS(SELECT 1 FROM prune_batch AS p WHERE "+match+")");err!=nil{return 0,err}
	result,err:=tx.ExecContext(ctx,"DELETE FROM candle_bars WHERE ("+key+",bar_time,trade_session) IN (SELECT "+key+",bar_time,trade_session FROM prune_batch)")
	if err!=nil{return 0,err}
	removed,err:=result.RowsAffected()
	if err!=nil{return 0,err}
	if removed!=int64(n){return 0,fmt.Errorf("prune row count mismatch: %d != %d",removed,n)}
	if err=tx.Commit();err!=nil{return 0,err}
	return n,nil
}

// Passive checkpoint cannot wait on another SQLite reader; no VACUUM on the
// running service. Released database pages are reusable rather than shrunk.
func(s *Store) Checkpoint(ctx context.Context) error {
	var busy,log,done int
	return s.db.QueryRowContext(ctx,"PRAGMA wal_checkpoint(PASSIVE)").Scan(&busy,&log,&done)
}
