package hub

import(
 "context"

 "github.com/One-Piecs/longbridge-hub/v2/hub/persistence"
)

// Deliberately narrower than the historical native-period allowlist.
// 15m/1h already have native dense, audit and restart fixtures. This
// window path still requires exact overlap and never synthesizes bars.
// Cross-count Fresh sharing has its own unchanged 1m/5m admission.
func persistentObservedWindowPeriod(period PeriodKey)bool{
 switch period{
 case Period1m,Period5m,Period15m,Period1h:return true
 default:return false
 }
}

// WindowTailCount is an admission heuristic, NOT coverage evidence.
// Use elapsed fixed-period buckets only as an upper-bound sizing hint;
// closures and sparse trading are never filled or interpreted as rows.
// A long weekend may still fit the minimum tail. No retry ladder: at
// most one bounded speculative tail followed by the ordinary full path.
func windowTailCount(oldLen,count int,last,now,step int64)int{
 if step<=0||count<200||count>1000||oldLen<2||last<=0||last>now{return 0}
 needed:=max(persistentTail,count-oldLen+2)
 elapsed:=(now-last)/step
 if elapsed<int64(count-needed){needed=max(needed,int(elapsed)+persistentTail)}
 if needed>=count{return 0}
 return needed
}

// mergeObservedWindow only joins an exact suffix of the observed closed
// window to a prefix of a single actual latest vendor response. Require
// at least two matching identities, including their complete values.
// No missing intervals or absent trades are inferred. All added rows
// are actual wire rows. Never modify the immutable input slices.
func mergeObservedWindow(old,tail []NormalizedCandlestick,count int,session SessionMode)([]NormalizedCandlestick,int,bool){
 if count<=0||len(old)<2||len(tail)<2||len(tail)>=count{return nil,0,false}
 for _,rows:=range [][]NormalizedCandlestick{old,tail}{
  for i,b:=range rows{
   if !eligibleDiskRow(b,session)||(i>0&&b.Time<=rows[i-1].Time){return nil,0,false}
  }
 }
 if tail[len(tail)-1].Time<old[len(old)-1].Time{return nil,0,false}
 first:=-1
 for i,b:=range old{if b.Time==tail[0].Time{first=i;break}}
 if first<=0{return nil,0,false}
 overlap:=len(old)-first
 if overlap<2||overlap>len(tail){return nil,0,false}
 for i:=0;i<overlap;i++{if !sameDiskBar(old[first+i],tail[i]){return nil,0,false}}
 if first+len(tail)<count{return nil,0,false}
 joined:=make([]NormalizedCandlestick,0,first+len(tail))
 joined=append(joined,old[:first]...)
 joined=append(joined,tail...)
 return joined[len(joined)-count:],count-len(tail),true
}

func(g *MarketGateway) tryObservedWindow(ctx context.Context,o *cacheObservation,count int,priority Priority)(rows []NormalizedCandlestick,hit,attempted bool,err error){
 if o==nil||o.auditSiblingGeneration==nil||count<200||count>1000{return nil,false,false,nil}
 period:=PeriodKey(o.key.Period);session:=SessionMode(o.key.Session)
 if !persistentObservedWindowPeriod(period){return nil,false,false,nil}
 p:=g.persistent
 io,cancel:=context.WithTimeout(ctx,persistentIOTimeout)
 old,verified,ok,readErr:=p.store.ReadPageWithAge(io,o.key,persistence.LatestObservedWindow,o.start.Add(-persistentProofAge).Unix(),o.start.Unix())
 cancel()
 if readErr!=nil{p.failures.Add(1);return nil,false,false,nil}
 if !ok||len(old)<2||!g.sameCacheScope(ctx,o){return nil,false,false,nil}
 cached:=fromDisk(old)
 for i,b:=range cached{
  if !eligibleDiskRow(b,session)||b.Time>nativeClosedBefore(period,o.start)||(i>0&&b.Time<=cached[i-1].Time){return nil,false,false,nil}
 }
 n:=windowTailCount(len(cached),count,cached[len(cached)-1].Time,o.start.Unix(),persistentStep(period))
 if n==0{return nil,false,false,nil}
 // Check source and sibling cut after reading the manifest, not just
 // the permission namespace. A concurrent newer write cannot bless a
 // previously copied window.
 current:=func()bool{
  if ctx.Err()!=nil||!g.sameCacheScope(ctx,o){return false}
  io,cancel:=context.WithTimeout(ctx,persistentIOTimeout);defer cancel()
  cut,err:=p.store.CaptureRejectionCut(io,o.key)
  return err==nil&&cut.Source==o.token&&cut.Sibling==*o.auditSiblingGeneration&&g.sameCacheScope(ctx,o)
 }
 if !current(){return nil,false,false,nil}
 tail,err:=g.wireLatest(ctx,o.key.Symbol,period,n,AdjustNone,session,priority)
 if err!=nil{return nil,false,true,err}
 p.windowTailRows.Add(int64(len(tail)))
 tail=sortCandlesCopy(tail)
 // A short successful page is not proof that the requested tail is
 // complete. On contradiction or an absent overlap invalidate the old
 // candidate before falling back, using only the original cut.
 merged,reused,valid:=mergeObservedWindow(cached,tail,count,session)
 if len(tail)!=n||!valid{
  o.wanted=persistence.Range{From:cached[0].Time,To:cached[len(cached)-1].Time}
  g.invalidateHistory(ctx,o)
  p.windowFallbacks.Add(1)
  return nil,false,true,nil
 }
 if !current(){
  p.windowFallbacks.Add(1)
  return nil,false,true,nil
 }
 // Advance only the record window, never its age or a dense proof.
 // The optional worker revalidates the original manifest and generation.
 g.queueMergedWindow(ctx,o,merged,tail,verified)
 p.hits.Add(1);p.merges.Add(1);p.windowMerges.Add(1);p.windowReusedRows.Add(int64(reused))
 return merged,true,true,nil
}
