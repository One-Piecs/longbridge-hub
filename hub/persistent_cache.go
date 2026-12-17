package hub

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/One-Piecs/longbridge-hub/v2/hub/persistence"
)

// Dense proofs use raw native US intraday rows only. No inferred no-trade
// buckets, session projection, aggregation or fresh reads.
const persistentTail = 20
const persistentProofAge = 24*time.Hour
const persistentIOTimeout = 100*time.Millisecond

type PersistentCacheHealth struct {
	Ready bool `json:"ready"`
	Hits int64 `json:"hits"`
	Misses int64 `json:"misses"`
	Errors int64 `json:"errors"`
	TailMerges int64 `json:"tailMerges"`
	GapFills int64 `json:"gapFills"`
	PageHits int64 `json:"pageHits"`
	PageWrites int64 `json:"pageWrites"`
	AuditWrites int64 `json:"auditWrites"`
	AuditRows int64 `json:"auditRows"`
	FreshWrites int64 `json:"freshWrites"`
	FreshRows int64 `json:"freshRows"`
	FreshWriteSkipped int64 `json:"freshWriteSkipped"`
	FreshWritePending int64 `json:"freshWritePending"`
	FreshWriteDropped int64 `json:"freshWriteDropped"`
	FreshWriteErrors int64 `json:"freshWriteErrors"`
	FreshWriteTimeouts int64 `json:"freshWriteTimeouts"`
	FreshWindowWrites int64 `json:"freshWindowWrites"`
	WindowMerges int64 `json:"windowMerges"`
	WindowReusedRows int64 `json:"windowReusedRows"`
	WindowTailRows int64 `json:"windowTailRows"`
	WindowFallbacks int64 `json:"windowFallbacks"`
	WindowRenewals int64 `json:"windowRenewals"`
	AuditSkippedEpoch int64 `json:"auditSkippedEpoch"`
	AuditSkippedScope int64 `json:"auditSkippedScope"`
	AuditSkippedPage int64 `json:"auditSkippedPage"`
	AuditSkippedCut int64 `json:"auditSkippedCut"`
	AuditSkippedCommit int64 `json:"auditSkippedCommit"`
	RejectedViews int64 `json:"rejectedViews"`
	DivergentViews int64 `json:"divergentViews"`
	EpochInvalidations int64 `json:"epochInvalidations"`
	DirtyPending int64 `json:"dirtyPending"`
	DirtyOverflow int64 `json:"dirtyOverflow"`
	Unsafe bool `json:"unsafe"`
	AllocatedBytes int64 `json:"allocatedBytes"`
	UsedBytes int64 `json:"usedBytes"`
	WALBytes int64 `json:"walBytes"`
	EvictedRows int64 `json:"evictedRows"`
	MaintenanceErrors int64 `json:"maintenanceErrors"`
}

type persistentCache struct {
	store *persistence.Store
	hits, misses, failures, merges, gapFills atomic.Int64
	pageHits,pageWrites atomic.Int64
	auditWrites,auditRows,dirtyPending,dirtyOverflow atomic.Int64
	freshWrites,freshRows,freshWriteSkipped atomic.Int64
	freshWritePending,freshWriteDropped,freshWriteErrors,freshWriteTimeouts,freshWindowWrites atomic.Int64
	windowMerges,windowReusedRows,windowTailRows,windowFallbacks,windowRenewals atomic.Int64
	auditSkippedEpoch,auditSkippedScope,auditSkippedPage,auditSkippedCut,auditSkippedCommit atomic.Int64
	unsafe atomic.Bool
	// Bounded TTL generation slots, indexed by symbol/period. Collisions
	// can only force harmless cache misses, never cross-series reuse.
	ttlVersions [256]atomic.Uint64
	rejectedViews,divergentViews,epochInvalidations atomic.Int64
	dirtyVersion atomic.Uint64
	closeOnce sync.Once
	retention time.Duration
	softBytes int64
	allocatedBytes,usedBytes,walBytes,evictedRows,maintenanceErrors atomic.Int64
	dirtyQ chan diskDirty
	freshQ chan freshWindowWork
	stopDirty chan struct{}
	dirtyDone chan struct{}
}

func newPersistentCache(cfg HubConfig) *persistentCache {
	if !cfg.PersistenceEnabled { return nil }
	days,soft,hard:=cfg.PersistenceRetentionDays,cfg.PersistenceSoftMB,cfg.PersistenceHardMB
	if days==0 {days=180};if soft==0{soft=5120};if hard==0{hard=10240}
	p:=&persistentCache{retention:time.Duration(days)*24*time.Hour,softBytes:int64(soft)*1024*1024}
	if days<1 || days>3650 || soft<1 || hard<=soft || hard>1048576 {p.failures.Add(1);return p}
	ctx,cancel:=context.WithTimeout(context.Background(),2*time.Second)
	defer cancel()
	s,err:=persistence.Open(ctx,cfg.PersistencePath)
	if err!=nil { p.failures.Add(1);return p }
	if err=s.ConfigureLimit(ctx,int64(hard)*1024*1024);err!=nil{_=s.Close();p.failures.Add(1);return p}
	if err=s.BeginRun(ctx);err!=nil { _=s.Close();p.failures.Add(1);return p }
	p.store=s
	p.dirtyQ=make(chan diskDirty,128)
	p.freshQ=make(chan freshWindowWork,16)
	p.stopDirty=make(chan struct{})
	p.dirtyDone=make(chan struct{})
	go p.runDirty()
	return p
}

func(p *persistentCache) health() *PersistentCacheHealth {
	if p==nil { return nil }
	return &PersistentCacheHealth{Ready:p.store!=nil && !p.unsafe.Load(),Hits:p.hits.Load(),Misses:p.misses.Load(),Errors:p.failures.Load(),TailMerges:p.merges.Load(),GapFills:p.gapFills.Load(),PageHits:p.pageHits.Load(),PageWrites:p.pageWrites.Load(),AuditWrites:p.auditWrites.Load(),AuditRows:p.auditRows.Load(),FreshWrites:p.freshWrites.Load(),FreshRows:p.freshRows.Load(),FreshWriteSkipped:p.freshWriteSkipped.Load(),FreshWritePending:p.freshWritePending.Load(),FreshWriteDropped:p.freshWriteDropped.Load(),FreshWriteErrors:p.freshWriteErrors.Load(),FreshWriteTimeouts:p.freshWriteTimeouts.Load(),FreshWindowWrites:p.freshWindowWrites.Load(),WindowMerges:p.windowMerges.Load(),WindowReusedRows:p.windowReusedRows.Load(),WindowTailRows:p.windowTailRows.Load(),WindowFallbacks:p.windowFallbacks.Load(),WindowRenewals:p.windowRenewals.Load(),AuditSkippedEpoch:p.auditSkippedEpoch.Load(),AuditSkippedScope:p.auditSkippedScope.Load(),AuditSkippedPage:p.auditSkippedPage.Load(),AuditSkippedCut:p.auditSkippedCut.Load(),AuditSkippedCommit:p.auditSkippedCommit.Load(),RejectedViews:p.rejectedViews.Load(),DivergentViews:p.divergentViews.Load(),EpochInvalidations:p.epochInvalidations.Load(),DirtyPending:p.dirtyPending.Load(),DirtyOverflow:p.dirtyOverflow.Load(),Unsafe:p.unsafe.Load(),AllocatedBytes:p.allocatedBytes.Load(),UsedBytes:p.usedBytes.Load(),WALBytes:p.walBytes.Load(),EvictedRows:p.evictedRows.Load(),MaintenanceErrors:p.maintenanceErrors.Load()}
}

func(p *persistentCache) close() {
	if p!=nil && p.store!=nil { p.closeOnce.Do(func(){
		close(p.stopDirty)
		<-p.dirtyDone
		ctx,cancel:=context.WithTimeout(context.Background(),2*time.Second)
		defer cancel()
		// A failed/overflowed invalidation cannot mark the run clean. The next
		// start discards proof (not rows) before it can serve disk data.
		if !p.unsafe.Load() && p.dirtyPending.Load()==0 { if err:=p.store.EndRun(ctx);err!=nil { p.failures.Add(1) } }
		_=p.store.Close()
	}) }
}

type cacheObservation struct {
	key persistence.Series
	token int64
	start time.Time
	epoch int64
	dirtyVersion uint64
	auditSiblingGeneration *int64 // pre-fetch two-view cut
	observed []NormalizedCandlestick // actual wire subset when merging
	wanted persistence.Range // nonzero for exact historical queries
}

func(g *MarketGateway) persistentKey(ctx context.Context,symbol string,period PeriodKey,adjust AdjustMode,session SessionMode) (persistence.Series,int64,bool) {
	return g.persistentKeyWithMeta(ctx,symbol,period,adjust,session,false,true)
}

func(g *MarketGateway) cachedPersistentKey(ctx context.Context,symbol string,period PeriodKey,adjust AdjustMode,session SessionMode) (persistence.Series,int64,bool) {
	return g.persistentKeyWithMeta(ctx,symbol,period,adjust,session,true,true)
}

func(g *MarketGateway) persistentKeyWithMeta(ctx context.Context,symbol string,period PeriodKey,adjust AdjustMode,session SessionMode,cachedOnly,requireIntegrity bool) (persistence.Series,int64,bool) {
	k,epoch,ok,_:=g.persistentKeyReason(ctx,symbol,period,adjust,session,cachedOnly,requireIntegrity)
	return k,epoch,ok
}

// Classification is returned only to the normal latest leader, not counted
// by incidental scope/TTL/audit probes. Preserve the original short circuits.
func(g *MarketGateway) persistentKeyReason(ctx context.Context,symbol string,period PeriodKey,adjust AdjustMode,session SessionMode,cachedOnly,requireIntegrity bool)(persistence.Series,int64,bool,latestBypass){
	p:=g.persistent
	if p==nil{return persistence.Series{},0,false,bypassDisabled}
	if p.store==nil{return persistence.Series{},0,false,bypassStore}
	if requireIntegrity&&(p.unsafe.Load()||p.dirtyPending.Load()!=0){return persistence.Series{},0,false,bypassIntegrity}
	if !persistentNativePeriod(period){return persistence.Series{},0,false,bypassPeriod}
	if adjust!=AdjustNone{return persistence.Series{},0,false,bypassAdjust}
	if MustDetectMarket(symbol)!=MarketUS{return persistence.Series{},0,false,bypassMarket}
	// Native hot reads never issue QueryUserQuoteProfile. On a cold
	// observation keep the existing bounded upstream Meta refresh path.
	var meta UpstreamMeta
	var err error
	if source,ok:=g.upstream.(interface{CachedPersistentMeta()(UpstreamMeta,bool)});ok{
		var valid bool
		meta,valid=source.CachedPersistentMeta()
		if !valid{
			if cachedOnly{return persistence.Series{},0,false,bypassMeta}
			meta,err=g.upstream.Meta(ctx)
		}
	}else{meta,err=g.upstream.Meta(ctx)}
	if err!=nil || !meta.Ready || meta.Status!="connected" || meta.MemberID==nil || *meta.MemberID<=0 || meta.QuoteLevel=="" { return persistence.Series{},0,false,bypassMeta }
	if meta.RecoveryState!=""&&meta.RecoveryState!=RecoveryStateConnected&&meta.RecoveryState!=RecoveryStateReady{return persistence.Series{},0,false,bypassRecovery}
	if source,ok:=g.upstream.(interface{UpstreamEpoch()int64});ok&&source.UpstreamEpoch()!=meta.Epoch{return persistence.Series{},0,false,bypassEpoch}
	keys,ok:=persistentEntitlementKeys(meta.Packages,g.now())
	if !ok{return persistence.Series{},0,false,bypassEntitlement}
	// Version the permission identity separately from the feed semantics.
	// Old metadata-derived namespaces remain isolated; never alias/migrate them.
	semantic:="longbridge-ws/raw-us-1m/v1"
	if period!=Period1m {semantic="longbridge-ws/raw-us-native/v1"}
	raw,err:=json.Marshal([]any{"entitlement-keyset/v3",semantic,g.config.Region,*meta.MemberID,canonicalPersistentQuoteLevel(meta.QuoteLevel),keys})
	if err!=nil { return persistence.Series{},0,false,bypassMeta }
	key:=persistence.Series{Namespace:fmt.Sprintf("%x",sha256.Sum256(raw)),Symbol:symbol,Period:string(period),Adjust:string(adjust),Session:string(session)}
	return key,meta.Epoch,true,bypassNone
}

// canonicalPersistentQuoteLevel sorts only the observed OpenAPI record grammar.
// Keep every complete entry verbatim; never drop a market, change a level,
// normalize case, or combine conflicting records. Unknown formats remain opaque.
func canonicalPersistentQuoteLevel(raw string) string {
	entries:=strings.Split(raw,";")
	seen:=make(map[string]bool,len(entries))
	for _,entry:=range entries{
		key,body,ok:=strings.Cut(entry,":")
		if !ok||len(key)!=4||seen[key]{return raw}
		for _,c:=range key{if !(c>='A'&&c<='Z'||c>='0'&&c<='9'){return raw}}
		fields:=strings.Split(body,"|")
		if len(fields)!=4||fields[0]!="OpenAPI"||fields[1]!=key||(fields[2]!="Global"&&fields[2]!="Mainland"){return raw}
		level:=fields[3]
		if level!="NBBO"&&level!="Delay"{
			n,ok:=strings.CutPrefix(level,"LV")
			if !ok||n==""{return raw}
			for _,c:=range n{if c<'0'||c>'9'{return raw}}
		}
		seen[key]=true
	}
	slices.Sort(entries)
	return strings.Join(entries,";")
}

// Package keys identify the currently authorized products. Presentation text,
// order and renewed validity windows are not identity. Validate every supplied
// window before canonicalizing; never let an expired or malformed duplicate
// silently disappear. Do not infer permission from a previously cached profile.
func persistentEntitlementKeys(packages []UpstreamPackageInfo,now time.Time)([]string,bool){
	keys:=make([]string,0,len(packages))
	for _,pkg:=range packages{
		if strings.TrimSpace(pkg.Key)==""{return nil,false}
		var start,end time.Time
		var err error
		if pkg.StartAt!=""{
			start,err=time.Parse(time.RFC3339Nano,pkg.StartAt)
			if err!=nil||start.After(now){return nil,false}
		}
		if pkg.EndAt!=""{
			end,err=time.Parse(time.RFC3339Nano,pkg.EndAt)
			if err!=nil||!end.After(now){return nil,false}
		}
		if !start.IsZero()&&!end.IsZero()&&!start.Before(end){return nil,false}
		keys=append(keys,pkg.Key)
	}
	slices.Sort(keys)
	return slices.Compact(keys),true
}

func(g *MarketGateway) observe(ctx context.Context,k persistence.Series,epoch int64) *cacheObservation {
	return g.observeWithAudit(ctx,k,epoch,true)
}

func(g *MarketGateway) observeWithAudit(ctx context.Context,k persistence.Series,epoch int64,audit bool) *cacheObservation {
	version:=g.persistent.dirtyVersion.Load()
	if g.persistent.unsafe.Load() || g.persistent.dirtyPending.Load()!=0 {return nil}
	io,cancel:=context.WithTimeout(ctx,persistentIOTimeout)
	defer cancel()
	var n,sibling int64
	var err error
	var siblingCut *int64
	if audit {
		n,sibling,err=g.persistent.store.BeginAuditObservation(io,k)
		siblingCut=&sibling
	}else{n,err=g.persistent.store.BeginObservation(io,k)}
	if err!=nil { g.persistent.failures.Add(1);return nil }
	if version!=g.persistent.dirtyVersion.Load() || g.persistent.dirtyPending.Load()!=0 {return nil}
	return &cacheObservation{key:k,token:n,start:g.now(),epoch:epoch,dirtyVersion:version,auditSiblingGeneration:siblingCut}
}

func(g *MarketGateway) sameCacheScope(ctx context.Context,o *cacheObservation) bool {
	k,epoch,ok:=g.cachedPersistentKey(ctx,o.key.Symbol,PeriodKey(o.key.Period),AdjustMode(o.key.Adjust),SessionMode(o.key.Session))
	return ok && k==o.key && epoch==o.epoch && !g.persistent.unsafe.Load() && g.persistent.dirtyPending.Load()==0 && g.persistent.dirtyVersion.Load()==o.dirtyVersion
}

func proofTime(e string,now time.Time) (time.Time,bool) {
	n,err:=strconv.ParseInt(strings.TrimPrefix(e,"dense-v1:"),10,64)
	t:=time.Unix(n,0)
	return t,err==nil && strings.HasPrefix(e,"dense-v1:") && !t.After(now) && now.Sub(t)<=persistentProofAge
}

func eligibleDiskRow(b NormalizedCandlestick,session SessionMode) bool {
	return !b.Ambiguous && b.Revision==0 && b.Quality=="" && b.ObservedAt=="" &&
		b.Timestamp==unixToISOUTC(b.Time) && b.Time%60==0 && validAuditCandle(b) &&
		candleSessionMatches(session,b.Session)
}

func persistentStep(period PeriodKey) int64 {
	if !persistentNativePeriod(period) || period==Period1d || period==Period1w{return 0}
	return int64(periodMinutes(period))*60
}

func denseDiskRows(rows []NormalizedCandlestick,session SessionMode) bool {
	return nativeDenseRows(rows,session,60)
}

func nativeDenseRows(rows []NormalizedCandlestick,session SessionMode,step int64) bool {
	if len(rows)==0 || step<=0 { return false }
	for i,b:=range rows {
		if !eligibleDiskRow(b,session) || (i>0 && (b.Time!=rows[i-1].Time+step || b.Session!=rows[i-1].Session)) { return false }
	}
	return true
}

func toDisk(rows []NormalizedCandlestick) []persistence.Bar {
	out:=make([]persistence.Bar,0,len(rows))
	for _,b:=range rows { out=append(out,persistence.Bar{Time:b.Time,Session:string(b.Session),Open:b.Open,High:b.High,Low:b.Low,Close:b.Close,Volume:b.Volume,Turnover:b.Turnover}) }
	return out
}

func fromDisk(rows []persistence.Bar) []NormalizedCandlestick {
	out:=make([]NormalizedCandlestick,0,len(rows))
	for _,b:=range rows { out=append(out,NormalizedCandlestick{Time:b.Time,Timestamp:unixToISOUTC(b.Time),Session:TradeSessionName(b.Session),Open:b.Open,High:b.High,Low:b.Low,Close:b.Close,Volume:b.Volume,Turnover:b.Turnover}) }
	return out
}

func(g *MarketGateway) readDisk(ctx context.Context,k persistence.Series,r persistence.Range) ([]NormalizedCandlestick,time.Time,bool) {
	v,ok:=g.planHistory(ctx,k,r)
	if !ok || v.missing!=0 || !nativeDenseRows(v.rows,SessionMode(k.Session),persistentStep(PeriodKey(k.Period))) { return nil,time.Time{},false }
	return v.rows,v.age,true
}

// saveDense does not invent empty bars, and never renews the age of a
// previously cached prefix merely because its recent overlap was checked.
func(g *MarketGateway) saveDense(ctx context.Context,o *cacheObservation,rows []NormalizedCandlestick,verified time.Time) bool {
	if o==nil || !nativeDenseRows(rows,SessionMode(o.key.Session),persistentStep(PeriodKey(o.key.Period))) { return false }
	return g.saveDiskProof(ctx,o,rows,verified)
}

func(g *MarketGateway) saveDiskProof(ctx context.Context,o *cacheObservation,rows []NormalizedCandlestick,verified time.Time) bool {
	if o==nil || len(rows)==0 || !g.sameCacheScope(ctx,o) || rows[len(rows)-1].Time>nativeClosedBefore(PeriodKey(o.key.Period),o.start) { return false }
	io,cancel:=context.WithTimeout(ctx,persistentIOTimeout)
	defer cancel()
	proof:=persistence.Proof{Range:persistence.Range{From:rows[0].Time,To:rows[len(rows)-1].Time},Evidence:fmt.Sprintf("dense-v1:%d",verified.Unix())}
	var err error
	if o.auditSiblingGeneration!=nil {
		observed:=o.observed
		if observed==nil{observed=rows}
		err=g.persistent.store.CommitObserved(io,o.key,o.token,*o.auditSiblingGeneration,toDisk(rows),&proof,toDisk(observed))
	}else{err=g.persistent.store.Commit(io,o.key,o.token,toDisk(rows),&proof)}
	if err!=nil {
		if !errors.Is(err,persistence.ErrStale){g.persistent.failures.Add(1)}
		g.invalidateHistory(ctx,&cacheObservation{key:o.key,token:o.token,wanted:proof.Range,auditSiblingGeneration:o.auditSiblingGeneration});return false
	}
	return g.sameCacheScope(ctx,o)
}

func(g *MarketGateway) wireLatest(ctx context.Context,symbol string,period PeriodKey,count int,adjust AdjustMode,session SessionMode,priority Priority) ([]NormalizedCandlestick,error) {
	cut:=g.captureRejectedPage(ctx,symbol,period,adjust,session)
	rows,err:=diagnoseCandleTask(&g.candleDiagnostics.normalTask,g.Limiter,ctx,priority,"candlesticks",func(inner context.Context)([]NormalizedCandlestick,error){
		return g.upstream.Candlesticks(inner,symbol,period,count,adjust,session)
	})
	g.rejectVendorPage(ctx,symbol,period,adjust,session,cut,err)
	return rows,err
}

func(g *MarketGateway) persistentLatest(ctx context.Context,symbol string,period PeriodKey,count int,adjust AdjustMode,session SessionMode,priority Priority) ([]NormalizedCandlestick,error) {
	full:=func()([]NormalizedCandlestick,error){return g.wireLatest(ctx,symbol,period,count,adjust,session,priority)}
	diag:=&g.candleDiagnostics
	bypass:=func(reason latestBypass)([]NormalizedCandlestick,error){diag.bypass[reason].Add(1);return full()}
	step:=persistentStep(period)
	if step<=0{return bypass(bypassPeriod)}
	k,epoch,ok,reason:=g.persistentKeyReason(ctx,symbol,period,adjust,session,false,true)
	if !ok{return bypass(reason)}
	if count<=0||count>1000{return bypass(bypassCount)}
	started:=time.Now()
	o:=g.observe(ctx,k,epoch)
	diag.reservation.record(time.Since(started))
	if o==nil{return bypass(bypassReservation)}
	diag.admitted.Add(1)
	if count>persistentTail {
		merged,hit,attempted,err:=g.tryObservedWindow(ctx,o,count,priority)
		if hit{diag.windowMerge.Add(1);return merged,err}
		if err!=nil{return merged,err}
		// At most one speculative vendor tail. A failed window attempt
		// must not make another dense-tail call before the full fallback.
		if !attempted{
			if merged,ok,err:=g.tryPersistentTail(ctx,o,count,priority);ok||err!=nil {if ok&&err==nil{diag.denseMerge.Add(1)};return merged,err }
		}
	}
	g.persistent.misses.Add(1)
	diag.admittedFull.Add(1)
	// A failed tail attempt may have consumed its observation. Always fence
	// the fallback full fetch independently.
	started=time.Now()
	o=g.observe(ctx,k,epoch)
	diag.reservation.record(time.Since(started))
	rows,err:=full()
	if err==nil && o!=nil {
		started:=time.Now()
		defer func(){diag.fullAdmission.record(time.Since(started))}()
		sorted:=sortCandlesCopy(rows)
		closed:=nativeClosedSuffix(sorted,o.start,session,step)
		// If the raw page is sparse, ambiguous or changes session, do not
		// let prior proof inside the observed closed envelope survive silently.
		end:=len(sorted)
		for end>0 && sorted[end-1].Time>o.start.Unix()-step-15 {end--}
		if end>0 && len(closed)!=end {
			o.wanted=persistence.Range{From:sorted[0].Time,To:sorted[end-1].Time}
			g.invalidateHistory(ctx,o)
		} else {g.saveDense(ctx,o,closed,o.start)}
	}
	return rows,err
}

func closedDiskSuffix(rows []NormalizedCandlestick,at time.Time,session SessionMode) []NormalizedCandlestick {
	return nativeClosedSuffix(rows,at,session,60)
}

func nativeClosedSuffix(rows []NormalizedCandlestick,at time.Time,session SessionMode,step int64) []NormalizedCandlestick {
	if step<=0{return nil}
	end:=len(rows)
	for end>0 && rows[end-1].Time>at.Unix()-step-15 { end-- }
	start:=end
	for start>0 {
		b:=rows[start-1]
		if !eligibleDiskRow(b,session) || (start<end && (rows[start].Time!=b.Time+step || rows[start].Session!=b.Session)) { break }
		start--
	}
	return rows[start:end]
}

func(g *MarketGateway) tryPersistentTail(ctx context.Context,o *cacheObservation,count int,priority Priority) ([]NormalizedCandlestick,bool,error) {
	step:=persistentStep(PeriodKey(o.key.Period))
	if step<=0{return nil,false,nil}
	io,cancel:=context.WithTimeout(ctx,persistentIOTimeout)
	r,ok,err:=g.persistent.store.LatestEnvelope(io,o.key)
	cancel()
	if err!=nil { g.persistent.failures.Add(1);return nil,false,nil }
	if !ok || r.To<o.start.Unix()-persistentTail*step || r.To-r.From<int64(count-persistentTail)*step { return nil,false,nil }
	r.From=max(r.From,r.To-int64(count-1)*step)
	old,age,ok:=g.readDisk(ctx,o.key,r)
	if !ok { return nil,false,nil }
	k:=o.key
	tail,err:=g.wireLatest(ctx,k.Symbol,PeriodKey(k.Period),persistentTail,AdjustMode(k.Adjust),SessionMode(k.Session),priority)
	if err!=nil {return nil,false,err}
	if len(tail)!=persistentTail {return nil,false,nil}
	tail=sortCandlesCopy(tail)
	merged,ok:=mergeNativeTail(old,tail,count,SessionMode(k.Session),step)
	if !ok {
		// A contradictory overlapping wire page invalidates the prior proof
		// before the original full fetch is attempted.
		o.wanted=r
		g.invalidateHistory(ctx,o)
		return nil,false,nil
	}
	closed:=nativeClosedSuffix(merged,o.start,SessionMode(k.Session),step)
	if len(closed)==0{return nil,false,nil}
	o.observed=make([]NormalizedCandlestick,0,len(tail))
	for _,b:=range tail{if b.Time>=closed[0].Time&&b.Time<=closed[len(closed)-1].Time{o.observed=append(o.observed,b)}}
	if len(o.observed)==0{return nil,false,nil}
	if !g.saveDense(ctx,o,closed,age) { return nil,false,nil }
	g.persistent.hits.Add(1)
	g.persistent.merges.Add(1)
	return merged,true,nil
}

func mergeDenseTail(old,tail []NormalizedCandlestick,count int,session SessionMode) ([]NormalizedCandlestick,bool) {
	return mergeNativeTail(old,tail,count,session,60)
}

func mergeNativeTail(old,tail []NormalizedCandlestick,count int,session SessionMode,step int64) ([]NormalizedCandlestick,bool) {
	if count<=0 || !nativeDenseRows(old,session,step) || !nativeDenseRows(tail,session,step) || tail[len(tail)-1].Time<old[len(old)-1].Time { return nil,false }
	i:=len(old)-1
	for i>=0 && old[i].Time>=tail[0].Time { i-- }
	if i<0 || i==len(old)-1 { return nil,false }
	// Require exact overlapping closed observations, including turnover.
	for j:=i+1;j<len(old);j++ {
		n:=j-i-1
		if n>=len(tail) || !sameDiskBar(old[j],tail[n]) { return nil,false }
	}
	merged:=append(append([]NormalizedCandlestick{},old[:i+1]...),tail...)
	if len(merged)<count || !nativeDenseRows(merged,session,step) { return nil,false }
	return merged[len(merged)-count:],true
}

func sameDiskBar(a,b NormalizedCandlestick) bool {
	if a.Time!=b.Time || a.Session!=b.Session || a.Open!=b.Open || a.High!=b.High || a.Low!=b.Low || a.Close!=b.Close || a.Volume!=b.Volume { return false }
	if a.Turnover==nil || b.Turnover==nil { return a.Turnover==nil && b.Turnover==nil }
	return *a.Turnover==*b.Turnover
}

// Only exact inclusive US market-local offset queries can be proven by
// dense minute coverage. Date mode, sparse pages and unknown cursor semantics
// retain the original vendor behavior.
func(g *MarketGateway) historyDiskRange(opts HistoryKlineOptions) (persistence.Range,bool) {
	if opts.Mode!="offset" || opts.Period!=Period1m || opts.Adjust!=AdjustNone || MustDetectMarket(opts.Symbol)!=MarketUS { return persistence.Range{},false }
	c:=g.HistoryCursorContract(opts.Datetime)
	if !c.Verified() || c.Timezone!=HistoryCursorTimezoneMarketLocal || c.Boundary!=HistoryCursorBoundaryInclusive || c.SecondsDropped { return persistence.Range{},false }
	// The accepted HTTP format may contain a space or T and optional :00.
	v:=strings.ReplaceAll(opts.Datetime,"T"," ")
	if len(v)==19 && strings.HasSuffix(v,":00") { v=v[:16] }
	t,err:=time.ParseInLocation("2006-01-02 15:04",v,tzNewYork)
	if err!=nil || t.In(tzNewYork).Format("2006-01-02 15:04")!=v { return persistence.Range{},false }
	// Reject ambiguous DST-fold local minutes.
	if t.Add(time.Hour).In(tzNewYork).Format("2006-01-02 15:04")==v || t.Add(-time.Hour).In(tzNewYork).Format("2006-01-02 15:04")==v { return persistence.Range{},false }
	n:=opts.Count
	if n<=0 { n=200 }
	if n>1000 { return persistence.Range{},false }
	a,b:=t.Unix(),t.Unix()
	if opts.Forward { b+=int64(n-1)*60 } else { a-=int64(n-1)*60 }
	return persistence.Range{From:a,To:b},a>0 && b<=g.now().Unix()-75
}

func(g *MarketGateway) persistentHistoryRead(ctx context.Context,opts HistoryKlineOptions) ([]NormalizedCandlestick,bool) {
	if g.persistent==nil || g.persistent.store==nil { return nil,false }
	r,ok:=g.historyDiskRange(opts)
	if !ok { return nil,false }
	k,epoch,ok:=g.cachedPersistentKey(ctx,opts.Symbol,opts.Period,opts.Adjust,opts.Session)
	if !ok { return nil,false }
	version:=g.persistent.dirtyVersion.Load()
	plan,ok:=g.planHistory(ctx,k,r)
	if ok && plan.missing==0 && g.sameCacheScope(ctx,&cacheObservation{key:k,epoch:epoch,dirtyVersion:version}) {
		g.persistent.hits.Add(1);return plan.rows,true
	}
	g.persistent.misses.Add(1)
	return nil,false
}

func(g *MarketGateway) persistentHistoryBegin(ctx context.Context,opts HistoryKlineOptions) *cacheObservation {
	if g.persistent==nil || g.persistent.store==nil { return nil }
	r,ok:=g.historyDiskRange(opts)
	if !ok { return nil }
	k,epoch,ok:=g.persistentKey(ctx,opts.Symbol,opts.Period,opts.Adjust,opts.Session)
	if !ok { return nil }
	o:=g.observe(ctx,k,epoch)
	if o!=nil { o.wanted=r }
	return o
}

func(g *MarketGateway) persistentHistoryCommit(ctx context.Context,o *cacheObservation,rows []NormalizedCandlestick) {
	if o==nil { return }
	rows=sortCandlesCopy(rows)
	if !exactHistoryRows(rows,o.wanted,SessionMode(o.key.Session)) {
		// An authoritative page that cannot substantiate the requested dense range
		// must not leave earlier coverage eligible for another cache hit.
		g.invalidateHistory(ctx,o)
		return
	}
	g.persistent.ttlSlot(o.key.Symbol,PeriodKey(o.key.Period)).bump()
	g.saveDiskProof(ctx,o,rows,o.start)
}
