package hub

import (
	"math"
	"testing"
	"time"
)

func TestCandlestickTimeUS_HK_CN(t *testing.T) {
	halfDays := map[string]struct{}{
		"2026-11-27": {},
	}

	// US overnight 20:00 and 23:59:59 ET belong to Overnight; 04:00 belongs to Pre.
	tsOvernight := time.Date(2026, 11, 24, 23, 59, 59, 0, tzNewYork).Unix()
	got, ok := CandlestickTime(MarketUS, "USMain", TradeSessionOvernight, halfDays, Period1m, tsOvernight)
	want := time.Date(2026, 11, 24, 23, 59, 0, 0, tzNewYork).Unix()
	if !ok || got != want {
		t.Fatalf("US overnight 23:59:59 -> (%d, %v), want (%d, true)", got, ok, want)
	}

	// US half-day (2026-11-27): Intraday ends at 13:00 ET, Post runs 13:00-17:00 ET.
	tsHalfOvertime := time.Date(2026, 11, 27, 13, 5, 0, 0, tzNewYork).Unix()
	if _, ok := CandlestickTime(MarketUS, "USMain", TradeSessionIntraday, halfDays, Period1m, tsHalfOvertime); ok {
		t.Fatal("expected US half-day 13:05 ET Intraday to fall outside session")
	}
	if _, ok := CandlestickTime(MarketUS, "USMain", TradeSessionPost, halfDays, Period5m, tsHalfOvertime); !ok {
		t.Fatal("expected US half-day 13:05 ET Post to be valid")
	}

	// HK closing auction 16:02 HKT within +10m timeout snaps to 16:00 HKT bar on 5m period (13:00 + 180m = 16:00).
	tsHKClosing := time.Date(2026, 11, 25, 16, 2, 0, 0, tzHongKong).Unix()
	hkGot, ok := CandlestickTime(MarketHK, "HKEquity", TradeSessionIntraday, nil, Period5m, tsHKClosing)
	hkWant := time.Date(2026, 11, 25, 16, 0, 0, 0, tzHongKong).Unix()
	if !ok || hkGot != hkWant {
		t.Fatalf("HK closing auction 16:02 -> (%d, %v), want (%d, true)", hkGot, ok, hkWant)
	}
	tsHKLate := time.Date(2026, 11, 25, 16, 11, 0, 0, tzHongKong).Unix()
	if _, ok := CandlestickTime(MarketHK, "HKEquity", TradeSessionIntraday, nil, Period5m, tsHKLate); ok {
		t.Fatal("expected HK 16:11 HKT past +10m timeout to be excluded")
	}

	// CN non-intraday session is rejected for >= 1d bars.
	tsUSPreDay := time.Date(2026, 11, 25, 6, 0, 0, 0, tzNewYork).Unix()
	if _, ok := CandlestickTime(MarketUS, "USMain", TradeSessionPre, nil, Period1d, tsUSPreDay); ok {
		t.Fatal("expected Pre session with Period1d to be excluded")
	}
}

func TestCandlestickAggregatorTradesAndQuoteDay(t *testing.T) {
	agg := newCandlestickAggregator("realtime")

	// 1. Subscribe CN 1m bars and merge trade (lotSize=100 for CN turnover).
	tOpen := time.Date(2026, 11, 25, 9, 30, 0, 0, tzShanghai)
	agg.setCalendar(MarketCN, "2026-11-25", "2026-11-25", []string{"2026-11-25"}, nil, tOpen.Add(-time.Hour), 24*time.Hour)
	agg.subscribeSeries("600519.SH", MarketCN, Period1m, SessionIntraday, "SHMainConnect", nil)

	// First trade creates a bar and emits isConfirmed=false.
	events := agg.onTrades("600519.SH", MarketCN, []NormalizedTrade{{
		Price:        1502,
		Volume:       2,
		Time:         tOpen.Add(20 * time.Second).Unix(),
		TradeSession: TradeSessionIntraday,
	}})
	if len(events) != 1 || events[0].IsConfirmed || events[0].Candlestick.High != 1502 || events[0].Candlestick.Volume != 2 {
		t.Fatalf("unexpected same-bar trade push: %+v", events)
	}
	if events[0].Candlestick.Turnover == nil || math.Abs(*events[0].Candlestick.Turnover-1502*200) > 0.01 {
		t.Fatalf("unexpected CN turnover (lotSize=100): %v", events[0].Candlestick.Turnover)
	}

	// Rollover publishes the new bar; the prior bar confirms after its grace period.
	eventsRollover := agg.onTrades("600519.SH", MarketCN, []NormalizedTrade{{
		Price:        1503,
		Volume:       1,
		Time:         tOpen.Add(65 * time.Second).Unix(),
		TradeSession: TradeSessionIntraday,
	}})
	if len(eventsRollover) != 1 || eventsRollover[0].IsConfirmed || eventsRollover[0].Candlestick.Time != tOpen.Add(time.Minute).Unix() {
		t.Fatalf("expected unconfirmed new bar on rollover, got %+v", eventsRollover)
	}
	confirmed := agg.FinalizeDue(tOpen.Add(time.Minute + candleFinalizationGrace))
	if len(confirmed) != 1 || !confirmed[0].IsConfirmed || confirmed[0].Candlestick.Time != tOpen.Unix() {
		t.Fatalf("expected confirmed previous bar after grace, got %+v", confirmed)
	}

	// 2. US Intraday odd-lot ("I") should update volume only, NOT High/Close price.
	aggUS := newCandlestickAggregator("confirmed")
	tUS := time.Date(2026, 11, 25, 10, 0, 0, 0, tzNewYork)
	aggUS.setCalendar(MarketUS, "2026-11-25", "2026-11-25", []string{"2026-11-25"}, nil, tUS.Add(-time.Hour), 24*time.Hour)
	aggUS.subscribeSeries("AAPL.US", MarketUS, Period1m, SessionAll, "USMain", nil)
	aggUS.onTrades("AAPL.US", MarketUS, []NormalizedTrade{{
		Price: 201, Volume: 50, Time: tUS.Unix(), TradeSession: TradeSessionIntraday,
	}})
	evOdd := aggUS.onTrades("AAPL.US", MarketUS, []NormalizedTrade{{
		Price:        250,
		Volume:       5,
		Time:         tUS.Add(10 * time.Second).Unix(),
		TradeType:    "I",
		TradeSession: TradeSessionIntraday,
	}})
	if len(evOdd) != 0 {
		t.Fatalf("confirmed mode should emit 0 events intra-bar, got %+v", evOdd)
	}
	evRollUS := aggUS.onTrades("AAPL.US", MarketUS, []NormalizedTrade{{
		Price:        202,
		Volume:       10,
		Time:         tUS.Add(time.Minute).Unix(),
		TradeSession: TradeSessionIntraday,
	}})
	if len(evRollUS) != 0 {
		t.Fatalf("confirmed mode emitted before grace: %+v", evRollUS)
	}
	confirmedUS := aggUS.FinalizeDue(tUS.Add(time.Minute + candleFinalizationGrace))
	if len(confirmedUS) != 1 || !confirmedUS[0].IsConfirmed {
		t.Fatalf("expected confirmed bar after grace, got %+v", confirmedUS)
	}
	if confirmedUS[0].Candlestick.High != 201 || confirmedUS[0].Candlestick.Volume != 55 {
		t.Fatalf("odd-lot trade should update volume only (55), keeping High=201; got %+v", confirmedUS[0].Candlestick)
	}
}

func TestUSFirstTradeReplacesUntouchedFlatZeroVolumeSeed(t *testing.T) {
	for _,tc:=range []struct{hour int;session TradeSessionName}{{10,TradeSessionIntraday},{8,TradeSessionPre},{17,TradeSessionPost},{21,TradeSessionOvernight}} {
		t.Run(string(tc.session),func(t *testing.T){
			at:=time.Date(2026,11,25,tc.hour,15,0,0,tzNewYork).Unix()
			seed:=NormalizedCandlestick{Time:at,Open:50.27,High:50.27,Low:50.27,Close:50.27,Session:tc.session,Quality:CandleQualityProvisional}
			s:=newCandleSeriesState("MUU.US",MarketUS,Period1m,SessionAll,"USMain",[]NormalizedCandlestick{seed})
			events:=s.applyTrade(nil,"realtime",NormalizedTrade{Time:at+1,Price:50.32,Volume:100,TradeSession:tc.session})
			if len(events)!=1{t.Fatalf("first trade events=%+v",events)}
			b:=events[0].Candlestick
			if events[0].IsConfirmed||!b.Ambiguous||b.Open!=50.32||b.High!=50.32||b.Low!=50.32||b.Close!=50.32||b.Volume!=100{
				t.Fatalf("placeholder entered traded range: %+v",events[0])
			}
			events=s.applyTrade(nil,"realtime",NormalizedTrade{Time:at+2,Price:50.30,Volume:50,TradeSession:tc.session})
			if len(events)!=1||events[0].Candlestick.Open!=50.32||events[0].Candlestick.Low!=50.30||events[0].Candlestick.Volume!=150{
				t.Fatalf("subsequent trade=%+v",events)
			}
			seed.Volume=25
			s=newCandleSeriesState("MUU.US",MarketUS,Period1m,SessionAll,"USMain",[]NormalizedCandlestick{seed})
			events=s.applyTrade(nil,"realtime",NormalizedTrade{Time:at+1,Price:50.32,Volume:100,TradeSession:tc.session})
			if len(events)!=1||events[0].Candlestick.Open!=50.27||events[0].Candlestick.Low!=50.27||events[0].Candlestick.Volume!=125{
				t.Fatalf("traded seed was reset: %+v",events)
			}
		})
	}
}

func TestUSVolumeOnlyTradeDoesNotReplaceFlatSeed(t *testing.T){
	at:=time.Date(2026,11,25,10,15,0,0,tzNewYork).Unix()
	seed:=NormalizedCandlestick{Time:at,Open:50.27,High:50.27,Low:50.27,Close:50.27,Session:TradeSessionIntraday}
	s:=newCandleSeriesState("MUU.US",MarketUS,Period1m,SessionIntraday,"USMain",[]NormalizedCandlestick{seed})
	s.applyTrade(nil,"realtime",NormalizedTrade{Time:at+1,Price:50.32,Volume:100,TradeType:"I",TradeSession:TradeSessionIntraday})
	b:=s.bars[0]
	if b.Open!=seed.Open||b.High!=seed.High||b.Low!=seed.Low||b.Close!=seed.Close||b.Volume!=100{t.Fatalf("volume-only trade changed prices: %+v",b)}
}
