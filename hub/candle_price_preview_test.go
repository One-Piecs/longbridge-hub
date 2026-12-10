package hub

import (
	"testing"
	"time"
)

func TestQuotePricePreviewUsesCalendarAndDoesNotMutateCandles(t *testing.T) {
	agg := newCandlestickAggregator("realtime") // native overnight synthesis stays off
	day := "2026-12-09"
	for _, tc := range []struct {
		hour, minute int
		session TradeSessionName
		ok bool
	}{
		{2,5,TradeSessionOvernight,true},
		{8,5,TradeSessionPre,true},
		{10,5,TradeSessionIntraday,true},
		{17,5,TradeSessionPost,true},
		{20,30,TradeSessionOvernight,false},
	} {
		t.Run(string(tc.session)+time.Date(2026,12,9,tc.hour,tc.minute,0,0,tzNewYork).Format("1504"), func(t *testing.T) {
			at := time.Date(2026,12,9,tc.hour,tc.minute,20,0,tzNewYork)
			agg.setCalendar(MarketUS,day,day,[]string{day},nil,at.Add(-time.Minute),calendarTTL)
			agg.subscribeSeries("AAPL.US",MarketUS,Period1m,SessionAll,"USMain",nil)
			price := 103.0
			q := NormalizedPushQuote{Symbol:"AAPL.US",Market:MarketUS,Time:at.Unix(),TradeSession:tc.session,LastDone:&price,CurrentVolume:5}
			got := agg.quotePricePreviews(q,at)
			if tc.ok {
				if len(got)!=1 || got[0].Session!=tc.session || got[0].Price!=price ||
					got[0].BarTime!=at.Truncate(time.Minute).Unix() || !got[0].HasTradeActivity {
					t.Fatalf("preview=%+v",got)
				}
			} else if len(got)!=0 {
				t.Fatalf("preview during maintenance=%+v",got)
			}
			if len(agg.series["AAPL.US"][Period1m].bars)!=0 {
				t.Fatal("price preview changed canonical bars")
			}
			if got := agg.quotePricePreviews(q,at.Add(3*time.Minute)); len(got)!=0 {
				t.Fatal("stale quote published as live preview")
			}
		})
	}
}


func TestQuotePricePreviewSameSecondDifferentPrice(t *testing.T) {
	agg := newCandlestickAggregator("realtime")
	at := time.Date(2026,12,9,23,14,20,0,tzNewYork)
	day := "2026-12-10"
	agg.setCalendar(MarketUS,day,day,[]string{day},nil,at.Add(-time.Minute),calendarTTL)
	bucket := at.Truncate(time.Minute).Unix()
	original := NormalizedCandlestick{Time:bucket,Open:34.39,High:34.50,Low:34.39,Close:34.50,Volume:13126,Session:TradeSessionOvernight}
	agg.subscribeSeries("SOXL.US",MarketUS,Period1m,SessionAll,"USMain",[]NormalizedCandlestick{original})
	series := agg.series["SOXL.US"][Period1m]
	tail := series.tails[TradeSessionOvernight]
	tail.priceTimeKnown,tail.lastPriceTime = true,at.Unix()
	price := 34.49
	q := NormalizedPushQuote{Symbol:"SOXL.US",Market:MarketUS,Time:at.Unix(),TradeSession:TradeSessionOvernight,LastDone:&price}
	if got := agg.quotePricePreviews(q,at);len(got)!=1||got[0].Price!=34.49{
		t.Fatalf("same-second differing quote was suppressed: %+v",got)
	}
	if got := agg.quotePricePreviews(q,at);len(got)!=0{t.Fatal("duplicate preview")}
	price=34.48
	if got := agg.quotePricePreviews(q,at);len(got)!=1||got[0].Price!=34.48{t.Fatal("second observation suppressed")}
	q.Time--
	if got:=agg.quotePricePreviews(q,at);len(got)!=0{t.Fatal("older trade-second quote accepted")}
	q.Time=at.Unix()+2
	if got:=agg.quotePricePreviews(q,at.Add(2*time.Second));len(got)!=1{t.Fatal("newer quote suppressed")}
	q.Time--
	if got:=agg.quotePricePreviews(q,at.Add(2*time.Second));len(got)!=0{t.Fatal("older than previous preview")}
	if series.bars[0]!=original||tail.candle!=original||tail.lastPriceTime!=at.Unix(){t.Fatal("preview changed canonical candle or trade watermark")}
}
