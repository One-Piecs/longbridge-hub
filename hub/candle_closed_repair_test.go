package hub

import (
	"testing"
	"time"
)

func TestClosedVendorRepairSealsOnlyClosedRows(t *testing.T){
	now:=time.Date(2026,12,9,10,5,30,0,tzNewYork)
	day:=now.Format("2006-01-02")
	a:=newCandlestickAggregator("realtime")
	a.setCalendar(MarketUS,day,day,[]string{day},nil,now.Add(-time.Minute),calendarTTL)
	old:=auditBar(now.Truncate(time.Minute).Add(-2*time.Minute).Unix(),100,TradeSessionIntraday)
	current:=auditBar(now.Truncate(time.Minute).Unix(),105,TradeSessionIntraday)
	a.subscribeSeries("AAPL.US",MarketUS,Period1m,SessionAll,"USMain",[]NormalizedCandlestick{old,current})
	cut:=a.captureCandleAudit("AAPL.US",Period1m)
	row:=old;row.Close=102;row.High=102;row.Volume=20
	got:=a.repairClosedCandles(cut,[]NormalizedCandlestick{row,current},now)
	if len(got)!=1 || got[0].Revision!=1 || got[0].Volume!=20 {t.Fatalf("repairs=%+v",got)}
	st:=a.series["AAPL.US"][Period1m]
	if st.tails[TradeSessionIntraday].candle!=current {t.Fatal("forming tail changed")}
	cut=a.captureCandleAudit("AAPL.US",Period1m)
	events:=a.onTrades("AAPL.US",MarketUS,[]NormalizedTrade{{Time:old.Time+10,Price:103,Volume:4,TradeSession:TradeSessionIntraday}})
	if len(events)!=1 || events[0].Gap==nil || events[0].Gap.Reason!="late_after_vendor_repair" {t.Fatalf("late=%+v",events)}
	if st.bars[0].Volume!=20 {t.Fatal("late trade inflated repaired volume")}
	if next:=a.repairClosedCandles(cut,[]NormalizedCandlestick{row},now);len(next)!=0 {t.Fatal("concurrent late trade not detected")}
	cut=a.captureCandleAudit("AAPL.US",Period1m)
	row.Volume=24
	got=a.repairClosedCandles(cut,[]NormalizedCandlestick{row},now)
	if len(got)!=1 || got[0].Revision!=2 || got[0].Volume!=24 {t.Fatalf("second repair=%+v",got)}
	a.subscribeSeries("AAPL.US",MarketUS,Period1m,SessionAll,"USMain",[]NormalizedCandlestick{old})
	if got:=a.repairClosedCandles(cut,[]NormalizedCandlestick{row},now);len(got)!=0 {t.Fatal("old generation repaired new series")}
}

func TestClosedRepairInsertsMissingBucketWithoutChangingTail(t *testing.T){
	now:=time.Date(2026,12,9,10,5,30,0,tzNewYork)
	day:=now.Format("2006-01-02")
	a:=newCandlestickAggregator("realtime")
	a.setCalendar(MarketUS,day,day,[]string{day},nil,now.Add(-time.Minute),calendarTTL)
	old:=auditBar(now.Truncate(time.Minute).Add(-3*time.Minute).Unix(),100,TradeSessionIntraday)
	current:=auditBar(now.Truncate(time.Minute).Unix(),105,TradeSessionIntraday)
	missing:=auditBar(old.Time+60,102,TradeSessionIntraday)
	a.subscribeSeries("AAPL.US",MarketUS,Period1m,SessionAll,"USMain",[]NormalizedCandlestick{old,current})
	got:=a.repairClosedCandles(a.captureCandleAudit("AAPL.US",Period1m),[]NormalizedCandlestick{missing},now)
	st:=a.series["AAPL.US"][Period1m]
	tail:=st.tails[TradeSessionIntraday]
	if len(got)!=1 || len(st.bars)!=3 || tail.index!=2 || st.bars[tail.index]!=current {t.Fatalf("insert=%+v tail=%+v",got,tail)}
}
