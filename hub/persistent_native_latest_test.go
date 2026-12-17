package hub

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v2/hub/persistence"
)

func nativeFixture(start int64,n int,step int64)[]NormalizedCandlestick{
	rows:=denseFixture(start,n)
	for i:=range rows{
		rows[i].Time=start+int64(i)*step
		rows[i].Timestamp=unixToISOUTC(rows[i].Time)
	}
	return rows
}

func TestNativeLatestRestartTailAndFresh(t *testing.T){
	for _,period:=range []PeriodKey{Period1m,Period2m,Period3m,Period5m,Period10m,Period15m,Period20m,Period30m,Period45m,Period1h,Period2h,Period3h,Period4h}{
		t.Run(string(period),func(t *testing.T){
			cfg,p,now:=persistentFixture(t)
			step:=persistentStep(period)
			start:=now.Unix()-62*step
			p.rows=nativeFixture(start,62,step)
			ctx:=context.Background()
			g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
			if _,err:=g.GetCandlesticks(ctx,"SOXL.US",period,60,AdjustNone,SessionAll,PriorityHigh);err!=nil{g.Close();t.Fatal(err)}
			// Diagnose a failed seed separately from a failed reopen/tail read.
			key,_,ok:=g.persistentKey(ctx,"SOXL.US",period,AdjustNone,SessionAll)
			if !ok{g.Close();t.Fatal("cold scope unavailable")}
			r,ok,err:=g.persistent.store.LatestRange(ctx,key)
			if err!=nil || !ok || r.From!=p.rows[2].Time || r.To!=p.rows[60].Time{
				health:=g.persistent.health();g.Close()
				t.Fatalf("cold seed proof range=%+v ok=%v err=%v health=%+v",r,ok,err,health)
			}
			g.Close()
			now=now.Add(time.Duration(3*step)*time.Second)
			p.rows=nativeFixture(start,65,step)
			g=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
			defer g.Close()
			got,err:=g.GetCandlesticks(ctx,"SOXL.US",period,60,AdjustNone,SessionAll,PriorityHigh)
			if err!=nil || !reflect.DeepEqual(got.Candles,p.rows[5:]) || !reflect.DeepEqual(p.counts,[]int{60,20}) || g.persistent.merges.Load()!=1{t.Fatalf("tail %v counts=%v err=%v health=%+v",period,p.counts,err,g.persistent.health())}
			if _,err=g.GetFreshCandlesticks(ctx,"SOXL.US",period,60,AdjustNone,SessionAll,PriorityHigh);err!=nil{t.Fatal(err)}
			if !reflect.DeepEqual(p.counts,[]int{60,20,60}){t.Fatalf("fresh: %v",p.counts)}
		})
	}
}

func TestNativeTailMismatchInvalidatesAndFallsBack(t *testing.T){
	cfg,p,now:=persistentFixture(t)
	step:=int64(300)
	start:=now.Unix()-62*step
	p.rows=nativeFixture(start,62,step)
	ctx:=context.Background()
	g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
	if _,err:=g.GetCandlesticks(ctx,"SOXL.US",Period5m,60,AdjustNone,SessionAll,PriorityHigh);err!=nil{g.Close();t.Fatal(err)}
	g.Close()
	now=now.Add(15*time.Minute)
	p.rows=nativeFixture(start,65,step)
	p.rows[55].Close=12
	g=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
	defer g.Close()
	got,err:=g.GetCandlesticks(ctx,"SOXL.US",Period5m,60,AdjustNone,SessionAll,PriorityHigh)
	if err!=nil || !reflect.DeepEqual(got.Candles,p.rows[5:]) || !reflect.DeepEqual(p.counts,[]int{60,20,60}) || g.persistent.merges.Load()!=0{t.Fatalf("fallback %v %v",p.counts,err)}
}

func TestNativeAuditPreservesGridAndExcludesForming(t *testing.T){
	cfg,p,now:=persistentFixture(t)
	ctx:=context.Background()
	step:=int64(900)
	// A grid anchored at :30 rather than assumed epoch-period alignment.
	start:=now.Unix()-42*step-60
	p.rows=nativeFixture(start,43,step)
	g:=NewMarketGateway(MarketGatewayOptions{Upstream:p,Config:cfg,Now:func()time.Time{return now}})
	defer g.Close()
	o:=g.beginPersistentAudit(ctx,"SOXL.US",Period15m,SessionAll,0)
	if o==nil{t.Fatal("scope unavailable")}
	g.finishPersistentAudit(ctx,o,p.rows[:30])
	o=g.beginPersistentAudit(ctx,"SOXL.US",Period15m,SessionAll,0)
	if o==nil{t.Fatal("scope unavailable")}
	p.rows[25].Close=12
	g.finishPersistentAudit(ctx,o,p.rows[20:])
	r:=persistence.Range{From:p.rows[0].Time,To:p.rows[41].Time}
	got,_,ok:=g.readDisk(ctx,o.key,r)
	if !ok || !reflect.DeepEqual(got,p.rows[:42]){t.Fatalf("audit range %v len=%d",ok,len(got))}
	v,err:=g.persistent.store.ReadRange(ctx,o.key,persistence.Range{From:p.rows[42].Time,To:p.rows[42].Time})
	if err!=nil || v.Covered || len(v.Bars)!=0{t.Fatalf("forming persisted: %+v %v",v,err)}
}

func TestNativeDenseRejectsSessionBoundaryAndGap(t *testing.T){
	old:=nativeFixture(6000,40,300)
	tail:=nativeFixture(6000+30*300,20,300)
	if _,ok:=mergeNativeTail(old,tail,40,SessionAll,300);!ok{t.Fatal("valid overlap rejected")}
	tail[19].Session=TradeSessionPost
	if _,ok:=mergeNativeTail(old,tail,40,SessionAll,300);ok{t.Fatal("session boundary accepted")}
	tail=nativeFixture(6000+30*300,20,300)
	tail[19].Time+=300;tail[19].Timestamp=unixToISOUTC(tail[19].Time)
	if _,ok:=mergeNativeTail(old,tail,40,SessionAll,300);ok{t.Fatal("gap accepted")}
}
