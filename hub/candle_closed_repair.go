package hub

import (
	"math"
	"reflect"
	"slices"
	"time"
)

// A cut is local to one subscription generation. No network I/O occurs
// while either the aggregator or subscription hub lock is held.
type candleAuditCut struct {
	series *candleSeriesState
	rows []NormalizedCandlestick
	sealed map[barRevisionKey]uint64
}

type closedCandleRepairer interface {
	captureCandleAudit(string, PeriodKey) *candleAuditCut
	repairClosedCandles(*candleAuditCut, []NormalizedCandlestick, time.Time) []NormalizedCandlestick
}

func (u *LongbridgeUpstream) captureCandleAudit(symbol string, period PeriodKey) *candleAuditCut {
	return u.candleAgg.captureCandleAudit(symbol,period)
}

func (u *LongbridgeUpstream) repairClosedCandles(cut *candleAuditCut, candidates []NormalizedCandlestick, at time.Time) []NormalizedCandlestick {
	return u.candleAgg.repairClosedCandles(cut,candidates,at)
}

func (a *candlestickAggregator) captureCandleAudit(symbol string, period PeriodKey) *candleAuditCut {
	a.mu.Lock()
	defer a.mu.Unlock()
	st := a.series[symbol][period]
	if st==nil || st.dirty || canonicalSecurityBoard(st.board)!="USMain" || st.market!=MarketUS || !isMinutePeriod(period) { return nil }
	cut:= &candleAuditCut{series:st,rows:slices.Clone(st.bars),sealed:make(map[barRevisionKey]uint64,len(st.vendorSealed))}
	for k,v:=range st.vendorSealed { cut.sealed[k]=v }
	return cut
}

func (a *candlestickAggregator) repairClosedCandles(cut *candleAuditCut, candidates []NormalizedCandlestick, at time.Time) []NormalizedCandlestick {
	if cut==nil { return nil }
	a.mu.Lock()
	defer a.mu.Unlock()
	st:=cut.series
	if a.series[st.symbol][st.period]!=st || st.dirty { return nil }
	var repaired []NormalizedCandlestick
	for _,row:=range candidates {
		if !validAuditCandle(row) || !st.sessionAllowed(row.Session) {continue}
		// Vendor history may cover quarantined overnight; verify the calendar
		// independently of whether native overnight trade synthesis is enabled.
		event:=time.Unix(row.Time,0)
		day:=event.In(tzNewYork).Format("2006-01-02")
		if row.Session==TradeSessionOvernight {day=overnightBusinessDay(schedUS,event)}
		cal,ok:=a.calendars[st.market]
		if !ok || at.Before(cal.fetchedAt) || !at.Before(cal.expiresAt) || day<cal.from || day>cal.to {continue}
		if _,ok:=cal.tradingDays[day];!ok {continue}
		bucket,ok:=CandlestickTime(st.market,st.board,row.Session,a.halfDays[st.market],st.period,row.Time)
		if !ok || bucket!=row.Time {continue}
		closeAt,ok:=candleCloseAt(st,row,a.halfDays[st.market])
		if !ok || at.Before(closeAt.Add(15*time.Second)) {continue}
		key:=barRevisionKey{time:row.Time,session:row.Session}
		i,found:=slices.BinarySearchFunc(st.bars,row,compareCandleIdentity)
		j,wasFound:=slices.BinarySearchFunc(cut.rows,row,compareCandleIdentity)
		if found!=wasFound || (found && !reflect.DeepEqual(st.bars[i],cut.rows[j])) ||
			st.vendorSealed[key]!=cut.sealed[key] {continue}
		if found { row.Revision=max(row.Revision,st.bars[i].Revision) }
		if row.Revision==math.MaxInt64 {continue}
		row.Revision++
		row.Quality=CandleQualityConfirmed
		row.Ambiguous=false
		row.ObservedAt=at.UTC().Format(time.RFC3339Nano)
		idx,inserted:=st.insertByTime(row)
		if inserted {
			for _,tail:=range st.tails {if tail.index>=idx {tail.index++}}
		}
		tail:=st.tails[row.Session]
		if tail==nil || row.Time>=tail.candle.Time {
			st.tails[row.Session]= &candleTail{index:idx,candle:row,openUpdated:true,finalized:true}
		}
		st.pending=slices.DeleteFunc(st.pending,func(b NormalizedCandlestick)bool{return compareCandleIdentity(b,row)==0})
		delete(st.barRevisionFingerprints,key)
		if st.vendorSealed==nil {st.vendorSealed=make(map[barRevisionKey]uint64)}
		st.vendorSealed[key]=0
		repaired=append(repaired,row)
		st.trim()
	}
	return repaired
}

// Do not guess whether a delayed trade is already in a vendor snapshot.
// Flag the exact row for another audit and leave its OHLCV unchanged.
func (s *candleSeriesState) sealedLate(at int64, session TradeSessionName)([]NormalizedPushCandlestick,bool){
	key:=barRevisionKey{time:at,session:session}
	n,ok:=s.vendorSealed[key]
	if !ok{return nil,false}
	s.vendorSealed[key]=n+1
	return []NormalizedPushCandlestick{{
		Symbol:s.symbol,Market:s.market,Period:s.period,
		Candlestick:NormalizedCandlestick{Time:at,Session:session},
		Gap:&CandleGap{From:at,To:at,Reason:"late_after_vendor_repair"},
	}},true
}
