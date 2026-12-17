package hub

import(
 "context"
 "errors"
 "fmt"
 "time"

 "github.com/One-Piecs/longbridge-hub/v2/hub/persistence"
)

// Optional writes share the existing persistence worker. The HTTP response
// still waits for the original conflict comparison, never for this write.
const freshWindowWriteTimeout=500*time.Millisecond

type freshWindowWork struct{
 g *MarketGateway
 observation cacheObservation
 bars []persistence.Bar
 proof *persistence.Proof
 mergedTail []persistence.Bar
 verified int64
}

func(g *MarketGateway) queueFreshWindow(ctx context.Context,o *cacheObservation,rows []NormalizedCandlestick,requested int){
 p:=g.persistent
 if p==nil||p.store==nil||o==nil{return}
 skip:=func(){p.freshWriteSkipped.Add(1)}
 if ctx.Err()!=nil||requested<200||requested>1000||len(rows)!=requested||o.auditSiblingGeneration==nil||!g.sameCacheScope(ctx,o){skip();return}
 period:=PeriodKey(o.key.Period);session:=SessionMode(o.key.Session)
 if !persistentObservedWindowPeriod(period){skip();return}
 for i,b:=range rows{
  if !eligibleDiskRow(b,session)||(i>0&&b.Time<=rows[i-1].Time){skip();return}
 }
 end:=len(rows)
 for end>0&&rows[end-1].Time>nativeClosedBefore(period,o.start){end--}
 if end==0{skip();return}
 closed:=rows[:end]
 var proof *persistence.Proof
 if nativeDenseRows(closed,session,persistentStep(period)){
  proof=&persistence.Proof{Range:persistence.Range{From:closed[0].Time,To:closed[len(closed)-1].Time},Evidence:fmt.Sprintf("dense-v1:%d",o.start.Unix())}
 }
 // Copy values, including optional turnover, before handing work to another
 // goroutine. The worker owns no response slices or request contexts.
 bars:=toDisk(closed)
 for i:=range bars{if bars[i].Turnover!=nil{v:=*bars[i].Turnover;bars[i].Turnover=&v}}
 work:=freshWindowWork{g:g,observation:*o,bars:bars,proof:proof,verified:o.start.Unix()}
 p.enqueueFreshWork(work)
}

func(p *persistentCache)enqueueFreshWork(work freshWindowWork){
 select{case <-p.stopDirty:p.freshWriteDropped.Add(1);return;default:}
 p.freshWritePending.Add(1)
 select{
 case p.freshQ<-work:
 default:p.freshWritePending.Add(-1);p.freshWriteDropped.Add(1)
 }
}

func(w freshWindowWork)apply(){
 g:=w.g;p:=g.persistent;o:=&w.observation
 defer p.freshWritePending.Add(-1)
 // No permission wire or recovery work from the background worker. The
 // native upstream implements the cached-meta accessor; other implementations
 // already use the existing in-process fixture contract for cached keys.
 ctx,cancel:=context.WithTimeout(context.Background(),freshWindowWriteTimeout);defer cancel()
 if !g.sameCacheScope(ctx,o){p.freshWriteSkipped.Add(1);return}
 p.ttlSlot(o.key.Symbol,PeriodKey(o.key.Period)).bump()
 var err error
 if w.mergedTail!=nil{
  if w.verified<g.now().Add(-persistentProofAge).Unix(){p.freshWriteSkipped.Add(1);return}
  err=p.store.CommitMergedWindow(ctx,o.key,o.token,*o.auditSiblingGeneration,w.bars,w.mergedTail,w.verified,g.now().Unix())
 }else{
  err=p.store.CommitFreshWindow(ctx,o.key,o.token,*o.auditSiblingGeneration,w.bars,w.verified,w.proof)
 }
 if err!=nil{
  p.freshWriteSkipped.Add(1)
  if errors.Is(err,persistence.ErrStale){return}
  // A derived candidate is optional and may cease to match the retained
  // identities. The original proof has not been renewed.
  if w.mergedTail!=nil&&errors.Is(err,persistence.ErrCoverage){return}
  p.freshWriteErrors.Add(1)
  if errors.Is(err,context.DeadlineExceeded)||ctx.Err()==context.DeadlineExceeded{p.freshWriteTimeouts.Add(1)}
  // Optional write failures cannot publish a partial proof. A contradictory
  // vendor observation was already compared synchronously. Still disable
  // disk reuse conservatively on unexpected store errors.
  p.failures.Add(1);p.unsafe.Store(true)
  return
 }
 if w.mergedTail!=nil{p.windowRenewals.Add(1);return}
 p.freshWrites.Add(1);p.freshRows.Add(int64(len(w.bars)));p.freshWindowWrites.Add(1)
}


func(g *MarketGateway)queueMergedWindow(ctx context.Context,o *cacheObservation,merged,tail []NormalizedCandlestick,verified int64){
 if !g.sameCacheScope(ctx,o)||ctx.Err()!=nil{return}
 cutoff:=nativeClosedBefore(PeriodKey(o.key.Period),o.start)
 m,n:=len(merged),len(tail)
 for m>0&&merged[m-1].Time>cutoff{m--}
 for n>0&&tail[n-1].Time>cutoff{n--}
 if n<2||n>=m{return}
 // A closed subset of the same exact merge; the store revalidates the
 // retained manifest and overlap before changing any durable state.
 clone:=func(rows []NormalizedCandlestick)[]persistence.Bar{
  out:=toDisk(rows)
  for i:=range out{if out[i].Turnover!=nil{v:=*out[i].Turnover;out[i].Turnover=&v}}
  return out
 }
 g.persistent.enqueueFreshWork(freshWindowWork{g:g,observation:*o,bars:clone(merged[:m]),mergedTail:clone(tail[:n]),verified:verified})
}
