// Package persistence implements the optional historical candle store.
// It has no dependency on the Hub's live subscription or transport state.
package persistence

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"

	_ "modernc.org/sqlite"
)

var (
	ErrStale = errors.New("obsolete candle observation")
	ErrInvalid = errors.New("invalid candle batch")
	ErrCoverage = errors.New("verified range would omit retained rows")
)

// Namespace must be supplied by an authenticated caller; it isolates feed,
// entitlement, account and data semantics. Never use an access token here.
type Series struct {
	Namespace, Symbol, Period, Adjust, Session string
}

type Range struct { From, To int64 } // inclusive Unix seconds

// Bar represents an eligible closed vendor row, not a live preview.
type Bar struct {
	Time int64
	Session string
	Open, High, Low, Close float64
	Volume int64
	Turnover *float64
	Revision int64 // store-owned
}

// Proof is explicit caller evidence, not inferred from count or endpoints.
// Only a verified planner may supply this after checking cursor, calendar,
// source, finality and omissions. No proof means rows only, never coverage.
type Proof struct {
	Range Range
	Evidence string
}

type Snapshot struct {
	Bars []Bar
	Covered bool
	Evidence string
}

type Store struct {
	db *sql.DB
	owner *os.File
	closeOnce sync.Once
	closeErr error
}

const key = "namespace,symbol,period,adjust_mode,session_mode"
const where = "namespace=? AND symbol=? AND period=? AND adjust_mode=? AND session_mode=?"

const schema = `
CREATE TABLE IF NOT EXISTS series_state (
 namespace TEXT NOT NULL, symbol TEXT NOT NULL, period TEXT NOT NULL,
 adjust_mode TEXT NOT NULL, session_mode TEXT NOT NULL, generation INTEGER NOT NULL,
 PRIMARY KEY(namespace,symbol,period,adjust_mode,session_mode)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS candle_bars (
 namespace TEXT NOT NULL, symbol TEXT NOT NULL, period TEXT NOT NULL,
 adjust_mode TEXT NOT NULL, session_mode TEXT NOT NULL,
 bar_time INTEGER NOT NULL, trade_session TEXT NOT NULL,
 open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL,
 volume INTEGER NOT NULL, turnover REAL, revision INTEGER NOT NULL,
 PRIMARY KEY(namespace,symbol,period,adjust_mode,session_mode,bar_time,trade_session)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS candle_coverage (
 namespace TEXT NOT NULL, symbol TEXT NOT NULL, period TEXT NOT NULL,
 adjust_mode TEXT NOT NULL, session_mode TEXT NOT NULL,
 start_time INTEGER NOT NULL, end_time INTEGER NOT NULL, evidence TEXT NOT NULL,
 PRIMARY KEY(namespace,symbol,period,adjust_mode,session_mode,start_time,end_time)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS candle_pages (
 namespace TEXT NOT NULL, symbol TEXT NOT NULL, period TEXT NOT NULL,
 adjust_mode TEXT NOT NULL, session_mode TEXT NOT NULL,
 request_key TEXT NOT NULL, verified_at INTEGER NOT NULL, identities TEXT NOT NULL,
 PRIMARY KEY(namespace,symbol,period,adjust_mode,session_mode,request_key)
) WITHOUT ROWID;
PRAGMA user_version=2;
`

// Open owns the local database exclusively for its lifetime. A single SQLite
// connection serializes writes and gives reads a consistent snapshot; no
// live-path caller should use it.
func Open(ctx context.Context, path string) (*Store, error) {
	if strings.TrimSpace(path) == "" { return nil, ErrInvalid }
	abs, err := filepath.Abs(path)
	if err != nil { return nil, err }
	if err = os.MkdirAll(filepath.Dir(abs), 0700); err != nil { return nil, err }
	f, err := os.OpenFile(abs, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil { return nil, err }
	if err = f.Close(); err != nil { return nil, err }
	abs,err=filepath.EvalSymlinks(abs)
	if err!=nil{return nil,err}
	owner,err:=lockOwner(abs+".lock")
	if err!=nil{return nil,err}
	keepOwner:=false
	defer func(){if !keepOwner{_ = owner.Close()}}()
	dsn := (&url.URL{Scheme:"file", Path:filepath.ToSlash(abs)}).String()
	// Windows drive paths need the leading slash in a file URI.
	if filepath.VolumeName(abs) != "" {
		dsn = (&url.URL{Scheme:"file", Path:"/"+filepath.ToSlash(abs)}).String()
	}
	db, err := sql.Open("sqlite", dsn)
	if err != nil { return nil, err }
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	s := &Store{db:db,owner:owner}
	if err = s.init(ctx); err != nil { db.Close(); return nil, err }
	keepOwner=true
	return s,nil
}

func (s *Store) init(ctx context.Context) error {
	var version int
	if err := s.db.QueryRowContext(ctx,"PRAGMA user_version").Scan(&version); err != nil { return err }
	if version != 0 && version != 1 && version != 2 { return fmt.Errorf("unsupported candle cache schema %d",version) }
	var mode string
	if err := s.db.QueryRowContext(ctx,"PRAGMA journal_mode=WAL").Scan(&mode); err != nil { return err }
	if mode != "wal" { return fmt.Errorf("candle cache WAL unavailable: %s",mode) }
	if _,err := s.db.ExecContext(ctx,"PRAGMA synchronous=FULL; PRAGMA busy_timeout=1000"); err != nil { return err }
	if version == 2 { return nil }
	tx,err := s.db.BeginTx(ctx,nil)
	if err != nil { return err }
	defer tx.Rollback()
	if _,err = tx.ExecContext(ctx,schema); err != nil { return err }
	return tx.Commit()
}

func (s *Store) Close() error {
	s.closeOnce.Do(func(){s.closeErr=errors.Join(s.db.Close(),s.owner.Close())})
	return s.closeErr
}

func (k Series) args() []any { return []any{k.Namespace,k.Symbol,k.Period,k.Adjust,k.Session} }

func (k Series) valid() bool {
	return strings.TrimSpace(k.Namespace)!="" && strings.TrimSpace(k.Symbol)!="" &&
		strings.TrimSpace(k.Period)!="" && (k.Adjust=="none" || k.Adjust=="forward") &&
		(k.Session=="all" || k.Session=="intraday")
}

func (r Range) valid() bool { return r.From>0 && r.To>=r.From }

func (b Bar) valid(k Series) bool {
	if b.Time<=0 || b.Volume<0 || b.Low>min(b.Open,b.Close) || b.High<max(b.Open,b.Close) { return false }
	switch b.Session {
	case "Intraday","Pre","Post","Overnight":
	default: return false
	}
	if k.Session=="intraday" && b.Session!="Intraday" { return false }
	for _,p:=range []float64{b.Open,b.High,b.Low,b.Close} {
		if p<=0 || math.IsNaN(p) || math.IsInf(p,0) { return false }
	}
	return b.Turnover==nil || (*b.Turnover>=0 && !math.IsNaN(*b.Turnover) && !math.IsInf(*b.Turnover,0))
}

// BeginObservation reserves a durable fencing token BEFORE a vendor fetch.
// An overlapping newer observation or invalidation fences the older response.
// Series-wide fencing is intentionally conservative; no token survives a
// competing observation even for disjoint ranges.
func (s *Store) BeginObservation(ctx context.Context,k Series) (int64,error) {
	if !k.valid() { return 0,ErrInvalid }
	return advance(ctx,s.db,k)
}

type queryRower interface { QueryRowContext(context.Context,string,...any) *sql.Row }

func advance(ctx context.Context,q queryRower,k Series) (int64,error) {
	var n int64
	err:=q.QueryRowContext(ctx,"INSERT INTO series_state ("+key+",generation) VALUES (?,?,?,?,?,1) ON CONFLICT DO UPDATE SET generation=generation+1 RETURNING generation",k.args()...).Scan(&n)
	return n,err
}

// Commit accepts only closed, validated vendor rows. It never infers absence
// or completeness. A verified range is an atomic caller-proven assertion.
func (s *Store) Commit(ctx context.Context,k Series,token int64,bars []Bar,proof *Proof) error {
	return s.commit(ctx,k,token,bars,proof,nil,nil,false)
}

// CommitAudit validates the sibling observation cut and revokes contradictory
// sibling proofs atomically with the source proof. It never copies rows.
func (s *Store) CommitAudit(ctx context.Context,k Series,token,siblingGeneration int64,bars []Bar,proof *Proof) error {
	if k.Adjust!="none"||siblingGeneration<0||proof==nil||len(bars)==0{return ErrInvalid}
	return s.CommitObserved(ctx,k,token,siblingGeneration,bars,proof,bars)
}

// CommitObserved writes a verified source proof, but compares the sibling
// only against actual wire observations, not a reused cached prefix.
func (s *Store) CommitObserved(ctx context.Context,k Series,token,siblingGeneration int64,bars []Bar,proof *Proof,observed []Bar) error {
 if k.Adjust!="none"||siblingGeneration<0||proof==nil||len(observed)==0{return ErrInvalid}
 byID:=make(map[pageIdentity]Bar,len(bars))
 for _,b:=range bars{byID[pageIdentity{b.Time,b.Session}]=b}
 for i,b:=range observed{
  old,ok:=byID[pageIdentity{b.Time,b.Session}]
  if !ok||!equalPageValue(old,b)||(i>0&&b.Time<=observed[i-1].Time){return ErrInvalid}
 }
 return s.commit(ctx,k,token,bars,proof,&siblingGeneration,observed,false)
}

// CommitFreshDense consumes a read-only pre-wire cut atomically. Unlike a
// reservation it does not fence audits merely because a fresh call started.
// A concurrent observation, dirty event or sibling change wins; the caller
// must not obtain a new cut for the old response.
func(s *Store) CommitFreshDense(ctx context.Context,k Series,cut RejectionCut,bars []Bar,proof Proof)error{
 step:=densePeriodSeconds(k.Period)
 if k.Adjust!="none"||cut.Source<0||cut.Sibling<0||step<=0||len(bars)==0||len(bars)>1000||proof.Range.From!=bars[0].Time||proof.Range.To!=bars[len(bars)-1].Time{return ErrInvalid}
 for i,b:=range bars{
  if b.Session!=bars[0].Session||(i>0&&b.Time-bars[i-1].Time!=step){return ErrInvalid}
 }
 return s.commit(ctx,k,cut.Source,bars,&proof,&cut.Sibling,bars,true)
}

func (s *Store) commit(ctx context.Context,k Series,token int64,bars []Bar,proof *Proof,siblingGeneration *int64,observed []Bar,readOnlyCut bool) error {
	if !k.valid() || token<0 || (!readOnlyCut&&token==0) || (proof!=nil && (!proof.Range.valid() || strings.TrimSpace(proof.Evidence)=="")) { return ErrInvalid }
	type identity struct { t int64; session string }
	seen:=make(map[identity]bool,len(bars))
	for _,b:=range bars {
		id:=identity{b.Time,b.Session}
		if !b.valid(k) || seen[id] || (proof!=nil && (b.Time<proof.Range.From || b.Time>proof.Range.To)) { return ErrInvalid }
		seen[id]=true
	}
	tx,err:=s.db.BeginTx(ctx,nil)
	if err!=nil { return err }
	defer tx.Rollback()
	current,err:=auditGeneration(ctx,tx,k)
	if err!=nil{return err}
	if current!=token{return ErrStale}
	if siblingGeneration!=nil {
		if err=checkAuditSibling(ctx,tx,k,*siblingGeneration);err!=nil{return err}
	}
	// Consume the token in the same transaction; it cannot be replayed.
	if _,err=advance(ctx,tx,k); err!=nil { return err }
	// A matching fresh observation must not discard unrelated exact pages.
	// A revision or new interior identity still invalidates their manifests.
	drop:=true
	if readOnlyCut{
		drop,err=observedConflict(ctx,tx,k,proof.Range,bars,false)
		if err!=nil{return err}
	}
	if drop{if err=dropPages(ctx,tx,k);err!=nil{return err}}
	if proof==nil {
		for _,b:=range bars {
			if err=upsert(ctx,tx,k,b);err!=nil{return err}
			if err=invalidate(ctx,tx,k,Range{b.Time,b.Time});err!=nil{return err}
		}
	} else if err=upsertBatch(ctx,tx,k,bars);err!=nil{return err}
	if proof!=nil {
		r:=proof.Range
		var count int
		if err=tx.QueryRowContext(ctx,"SELECT count(*) FROM candle_bars WHERE "+where+" AND bar_time BETWEEN ? AND ?",append(k.args(),r.From,r.To)...).Scan(&count);err!=nil { return err }
		if count!=len(bars) { return ErrCoverage }
		if err=replaceProofRange(ctx,tx,k,r);err!=nil { return err }
		if _,err=tx.ExecContext(ctx,"INSERT INTO candle_coverage ("+key+",start_time,end_time,evidence) VALUES (?,?,?,?,?,?,?,?)",append(k.args(),r.From,r.To,proof.Evidence)...);err!=nil { return err }
	}
	if siblingGeneration!=nil && *siblingGeneration>0 {
		if err=reconcileAuditSibling(ctx,tx,k,Range{observed[0].Time,observed[len(observed)-1].Time},observed);err!=nil{return err}
	}
	return tx.Commit()
}

const upsertPrefix = "INSERT INTO candle_bars ("+key+",bar_time,trade_session,open,high,low,close,volume,turnover,revision) VALUES "
const upsertRow = "(?,?,?,?,?,?,?,?,?,?,?,?,?,0)"
const upsertConflict = `
ON CONFLICT DO UPDATE SET open=excluded.open,high=excluded.high,low=excluded.low,
close=excluded.close,volume=excluded.volume,turnover=excluded.turnover,revision=candle_bars.revision+1
WHERE candle_bars.open IS NOT excluded.open OR candle_bars.high IS NOT excluded.high
OR candle_bars.low IS NOT excluded.low OR candle_bars.close IS NOT excluded.close
OR candle_bars.volume IS NOT excluded.volume OR candle_bars.turnover IS NOT excluded.turnover`

func upsert(ctx context.Context,tx *sql.Tx,k Series,b Bar) error {
	_,err:=tx.ExecContext(ctx,upsertPrefix+upsertRow+upsertConflict,append(k.args(),b.Time,b.Session,b.Open,b.High,b.Low,b.Close,b.Volume,b.Turnover)...)
	return err
}

// Bound each SQL statement to 832 parameters, below even the historical
// SQLite 999-variable limit. All chunks share the caller's transaction.
func upsertBatch(ctx context.Context,tx *sql.Tx,k Series,bars []Bar)error{
	const batch=64
	for from:=0;from<len(bars);from+=batch{
		chunk:=bars[from:min(from+batch,len(bars))]
		args:=make([]any,0,13*len(chunk))
		for _,b:=range chunk{
			args=append(args,k.args()...)
			args=append(args,b.Time,b.Session,b.Open,b.High,b.Low,b.Close,b.Volume,b.Turnover)
		}
		q:=upsertPrefix+strings.Repeat(upsertRow+",",len(chunk)-1)+upsertRow+upsertConflict
		if _,err:=tx.ExecContext(ctx,q,args...);err!=nil{return err}
	}
	return nil
}

func invalidate(ctx context.Context,tx *sql.Tx,k Series,r Range) error {
	_,err:=tx.ExecContext(ctx,"DELETE FROM candle_coverage WHERE "+where+" AND start_time<=? AND end_time>=?",append(k.args(),r.To,r.From)...)
	return err
}

// MarkDirty fences any in-flight observations and invalidates intersecting
// coverage without deleting displayable rows.
func (s *Store) MarkDirty(ctx context.Context,k Series,r Range) error {
	if !k.valid() || !r.valid() { return ErrInvalid }
	tx,err:=s.db.BeginTx(ctx,nil)
	if err!=nil { return err }
	defer tx.Rollback()
	if _,err=advance(ctx,tx,k);err!=nil { return err }
	if err=dropPages(ctx,tx,k);err!=nil{return err}
	if err=invalidate(ctx,tx,k,r);err!=nil { return err }
	return tx.Commit()
}

// ReadRange returns observed rows and proof coverage from the same snapshot.
// M1 intentionally does not infer unions of adjacent coverage records.
func (s *Store) ReadRange(ctx context.Context,k Series,r Range) (Snapshot,error) {
	if !k.valid() || !r.valid() { return Snapshot{},ErrInvalid }
	tx,err:=s.db.BeginTx(ctx,nil)
	if err!=nil { return Snapshot{},err }
	defer tx.Rollback()
	var out Snapshot
	err=tx.QueryRowContext(ctx,"SELECT evidence FROM candle_coverage WHERE "+where+" AND start_time<=? AND end_time>=? ORDER BY start_time DESC,end_time ASC LIMIT 1",append(k.args(),r.From,r.To)...).Scan(&out.Evidence)
	if err!=nil && !errors.Is(err,sql.ErrNoRows) { return Snapshot{},err }
	out.Covered=err==nil
	rows,err:=tx.QueryContext(ctx,"SELECT bar_time,trade_session,open,high,low,close,volume,turnover,revision FROM candle_bars WHERE "+where+" AND bar_time BETWEEN ? AND ? ORDER BY bar_time,trade_session",append(k.args(),r.From,r.To)...)
	if err!=nil { return Snapshot{},err }
	defer rows.Close()
	for rows.Next() {
		var b Bar
		if err=rows.Scan(&b.Time,&b.Session,&b.Open,&b.High,&b.Low,&b.Close,&b.Volume,&b.Turnover,&b.Revision);err!=nil { return Snapshot{},err }
		out.Bars=append(out.Bars,b)
	}
	if err=rows.Err();err!=nil { return Snapshot{},err }
	if err=rows.Close();err!=nil { return Snapshot{},err }
	return out,tx.Commit()
}

// LatestRange locates the newest proven interval. Callers must ReadRange
// again (including its evidence) before using any rows.
func (s *Store) LatestRange(ctx context.Context,k Series) (Range,bool,error) {
	if !k.valid() { return Range{},false,ErrInvalid }
	var r Range
	err:=s.db.QueryRowContext(ctx,"SELECT start_time,end_time FROM candle_coverage WHERE "+where+" ORDER BY end_time DESC,start_time ASC LIMIT 1",k.args()...).Scan(&r.From,&r.To)
	if errors.Is(err,sql.ErrNoRows) { return Range{},false,nil }
	return r,err==nil,err
}

// Fragments is a consistent read of the requested rows and all intersecting
// proof records. The planner, not the store, interprets their evidence.
type Fragments struct {
	Bars []Bar
	Proofs []Proof
}

func (s *Store) ReadFragments(ctx context.Context,k Series,r Range) (Fragments,error) {
	step:=densePeriodSeconds(k.Period)
	if !k.valid() || !r.valid() || step<=0 || r.To-r.From>=1000*step { return Fragments{},ErrInvalid }
	tx,err:=s.db.BeginTx(ctx,nil)
	if err!=nil { return Fragments{},err }
	defer tx.Rollback()
	var out Fragments
	rows,err:=tx.QueryContext(ctx,"SELECT start_time,end_time,evidence FROM candle_coverage WHERE "+where+" AND start_time<=? AND end_time>=? ORDER BY start_time,end_time",append(k.args(),r.To,r.From)...)
	if err!=nil { return Fragments{},err }
	for rows.Next() {
		var p Proof
		if err=rows.Scan(&p.Range.From,&p.Range.To,&p.Evidence);err!=nil { rows.Close();return Fragments{},err }
		if len(out.Proofs)>=1000 {rows.Close();return Fragments{},ErrInvalid}
		out.Proofs=append(out.Proofs,p)
	}
	err=rows.Err()
	rows.Close()
	if err!=nil { return Fragments{},err }
	rows,err=tx.QueryContext(ctx,"SELECT bar_time,trade_session,open,high,low,close,volume,turnover,revision FROM candle_bars WHERE "+where+" AND bar_time BETWEEN ? AND ? ORDER BY bar_time,trade_session",append(k.args(),r.From,r.To)...)
	if err!=nil { return Fragments{},err }
	for rows.Next() {
		var b Bar
		if err=rows.Scan(&b.Time,&b.Session,&b.Open,&b.High,&b.Low,&b.Close,&b.Volume,&b.Turnover,&b.Revision);err!=nil { rows.Close();return Fragments{},err }
		if len(out.Bars)>=1000 {rows.Close();return Fragments{},ErrInvalid}
		out.Bars=append(out.Bars,b)
	}
	err=rows.Err()
	rows.Close()
	if err!=nil { return Fragments{},err }
	return out,tx.Commit()
}

// InvalidateObservation removes proof only if this observation still owns the
// series fence. A delayed failed response cannot invalidate a newer commit.
func (s *Store) InvalidateObservation(ctx context.Context,k Series,token int64,r Range) error {
	return s.invalidateObservation(ctx,k,token,r,nil)
}

func (s *Store) InvalidateAuditObservation(ctx context.Context,k Series,token,siblingGeneration int64,r Range) error {
	if k.Adjust!="none"||siblingGeneration<0{return ErrInvalid}
	return s.invalidateObservation(ctx,k,token,r,&siblingGeneration)
}

func (s *Store) invalidateObservation(ctx context.Context,k Series,token int64,r Range,siblingGeneration *int64) error {
	if !k.valid() || !r.valid() || token<=0 { return ErrInvalid }
	tx,err:=s.db.BeginTx(ctx,nil)
	if err!=nil { return err }
	defer tx.Rollback()
	var current int64
	err=tx.QueryRowContext(ctx,"SELECT generation FROM series_state WHERE "+where,k.args()...).Scan(&current)
	if errors.Is(err,sql.ErrNoRows) { return ErrStale }
	if err!=nil { return err }
	if token!=current { return ErrStale }
	if _,err=advance(ctx,tx,k);err!=nil { return err }
	if err=dropPages(ctx,tx,k);err!=nil{return err}
	if err=invalidate(ctx,tx,k,r);err!=nil { return err }
	// A sparse/invalid audit page proves no completeness. Revoke matching
	// sibling coverage only if that view has not acquired a newer cut.
	if siblingGeneration!=nil&&*siblingGeneration>0 {
		err=checkAuditSibling(ctx,tx,k,*siblingGeneration)
		if err==nil {err=revokeAuditSibling(ctx,tx,auditSibling(k),r)}
		if err!=nil&&!errors.Is(err,ErrStale){return err}
	}
	return tx.Commit()
}

// replaceProofRange preserves only the unaffected part of dense minute proofs.
// Generic evidence is conservatively discarded on intersection.
func replaceProofRange(ctx context.Context,tx *sql.Tx,k Series,r Range) error {
	rows,err:=tx.QueryContext(ctx,"SELECT start_time,end_time,evidence FROM candle_coverage WHERE "+where+" AND start_time<=? AND end_time>=?",append(k.args(),r.To,r.From)...)
	if err!=nil { return err }
	var keep []Proof
	for rows.Next() {
		var p Proof
		if err=rows.Scan(&p.Range.From,&p.Range.To,&p.Evidence);err!=nil { rows.Close();return err }
		step:=densePeriodSeconds(k.Period)
		if step<=0 || !strings.HasPrefix(p.Evidence,"dense-v1:") || p.Range.From%60!=0 || r.From%60!=0 || (p.Range.To-p.Range.From)%step!=0 || (r.To-r.From)%step!=0 || (r.From-p.Range.From)%step!=0 {continue}
		if p.Range.From<r.From { keep=append(keep,Proof{Range{p.Range.From,r.From-step},p.Evidence}) }
		if p.Range.To>r.To { keep=append(keep,Proof{Range{r.To+step,p.Range.To},p.Evidence}) }
	}
	err=rows.Err()
	rows.Close()
	if err!=nil { return err }
	if err=invalidate(ctx,tx,k,r);err!=nil {return err}
	for _,p:=range keep {
		if _,err=tx.ExecContext(ctx,"INSERT OR IGNORE INTO candle_coverage ("+key+",start_time,end_time,evidence) VALUES (?,?,?,?,?,?,?,?)",append(k.args(),p.Range.From,p.Range.To,p.Evidence)...);err!=nil{return err}
	}
	return nil
}

// LatestEnvelope is only a candidate boundary, never proof of continuity.
func (s *Store) LatestEnvelope(ctx context.Context,k Series)(Range,bool,error) {
	if !k.valid(){return Range{},false,ErrInvalid}
	var lo,hi sql.NullInt64
	err:=s.db.QueryRowContext(ctx,"SELECT min(start_time),max(end_time) FROM candle_coverage WHERE "+where,k.args()...).Scan(&lo,&hi)
	return Range{lo.Int64,hi.Int64},err==nil && lo.Valid && hi.Valid,err
}

// InvalidateSymbol fences all scopes and session views of a known symbol.
// Used only by the asynchronous dirty worker, never by realtime callbacks.
func (s *Store) InvalidateSymbol(ctx context.Context,symbol,period string,at int64) error {
	if at<=0{return ErrInvalid}
	return s.InvalidateSymbolGap(ctx,symbol,period,at,at)
}

// InvalidateSymbolGap conservatively includes both boundary buckets.
// A zero pair means the affected interval is unknown, not an empty gap.
func (s *Store) InvalidateSymbolGap(ctx context.Context,symbol,period string,from,to int64) error {
	if symbol==""||period==""||from<0||to<from||(from==0&&to!=0){return ErrInvalid}
	tx,err:=s.db.BeginTx(ctx,nil)
	if err!=nil{return err}
	defer tx.Rollback()
	if _,err=tx.ExecContext(ctx,"UPDATE series_state SET generation=generation+1 WHERE symbol=? AND period=?",symbol,period);err!=nil{return err}
	if _,err=tx.ExecContext(ctx,"DELETE FROM candle_pages WHERE symbol=? AND period=?",symbol,period);err!=nil{return err}
	if from==0{
		_,err=tx.ExecContext(ctx,"DELETE FROM candle_coverage WHERE symbol=? AND period=?",symbol,period)
	}else{
		_,err=tx.ExecContext(ctx,"DELETE FROM candle_coverage WHERE symbol=? AND period=? AND start_time<=? AND end_time>=?",symbol,period,to,from)
	}
	if err!=nil{return err}
	return tx.Commit()
}

// RevokeTransportProofs fences every retained observation and removes all
// reusable coverage/offset manifests, in one transaction. An unbounded
// transport gap does not provide a trustworthy time or symbol boundary.
// Rows remain candidates for later vendor revalidation, never proof.
func(s *Store) RevokeTransportProofs(ctx context.Context)error{
 tx,err:=s.db.BeginTx(ctx,nil);if err!=nil{return err};defer tx.Rollback()
 if _,err=tx.ExecContext(ctx,"DELETE FROM candle_pages; DELETE FROM candle_coverage; UPDATE series_state SET generation=generation+1");err!=nil{return err}
 return tx.Commit()
}

// BeginRun is for an exclusively owned Hub database, not shared by multiple
// Hub processes. A crash leaves the marker set; the next start discards
// reusable proof and fences old tokens atomically, retaining observed rows.
func (s *Store) BeginRun(ctx context.Context) error {
	tx,err:=s.db.BeginTx(ctx,nil)
	if err!=nil{return err}
	defer tx.Rollback()
	if _,err=tx.ExecContext(ctx,"CREATE TABLE IF NOT EXISTS cache_run (id INTEGER PRIMARY KEY CHECK(id=1), active INTEGER NOT NULL)");err!=nil{return err}
	var active int
	err=tx.QueryRowContext(ctx,"SELECT active FROM cache_run WHERE id=1").Scan(&active)
	if err!=nil && !errors.Is(err,sql.ErrNoRows){return err}
	if active!=0 {
		if _,err=tx.ExecContext(ctx,"DELETE FROM candle_pages; DELETE FROM candle_coverage; UPDATE series_state SET generation=generation+1");err!=nil{return err}
	}
	if _,err=tx.ExecContext(ctx,"INSERT INTO cache_run(id,active) VALUES(1,1) ON CONFLICT(id) DO UPDATE SET active=1");err!=nil{return err}
	return tx.Commit()
}

func (s *Store) EndRun(ctx context.Context) error {
	_,err:=s.db.ExecContext(ctx,"UPDATE cache_run SET active=0 WHERE id=1")
	return err
}

// Dense proof splitting uses only native fixed intraday grids, never calendar periods.
func densePeriodSeconds(p string)int64{
	switch p{
	case "1m":return 60
	case "2m":return 120
	case "3m":return 180
	case "5m":return 300
	case "10m":return 600
	case "15m":return 900
	case "20m":return 1200
	case "30m":return 1800
	case "45m":return 2700
	case "1h":return 3600
	case "2h":return 7200
	case "3h":return 10800
	case "4h":return 14400
	}
	return 0
}
