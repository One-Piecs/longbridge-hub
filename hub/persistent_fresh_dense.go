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
}

func(g *MarketGateway) queueFreshWindow(ctx context.Context,o *cacheObservation,rows []NormalizedCandlestick,requested int){
 p:=g.persistent
 if p==nil||p.store==nil||o==nil{return}
 skip:=func(){p.freshWriteSkipped.Add(1)}
 if ctx.Err()!=nil||requested<200||requested>1000||len(rows)!=requested||o.auditSiblingGeneration==nil||!g.sameCacheScope(ctx,o){skip();return}
 period:=PeriodKey(o.key.Period);session:=SessionMode(o.key.Session)
 if period!=Period1m&&period!=Period5m{skip();return}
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
 work:=freshWindowWork{g:g,observation:*o,bars:bars,proof:proof}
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
 err:=p.store.CommitFreshWindow(ctx,o.key,o.token,*o.auditSiblingGeneration,w.bars,o.start.Unix(),w.proof)
 if err!=nil{
  p.freshWriteSkipped.Add(1)
  if errors.Is(err,persistence.ErrStale){return}
  p.freshWriteErrors.Add(1)
  if errors.Is(err,context.DeadlineExceeded)||ctx.Err()==context.DeadlineExceeded{p.freshWriteTimeouts.Add(1)}
  // Optional write failures cannot publish a partial proof. A contradictory
  // vendor observation was already compared synchronously. Still disable
  // disk reuse conservatively on unexpected store errors.
  p.failures.Add(1);p.unsafe.Store(true)
  return
 }
 p.freshWrites.Add(1);p.freshRows.Add(int64(len(w.bars)));p.freshWindowWrites.Add(1)
}
