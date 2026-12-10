package hub

import(
	"testing"
	"time"

	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
)

func TestCheckedVendorCandlesRejectInvalidPages(t *testing.T){
	row:=func()*quotev1.Candlestick{return &quotev1.Candlestick{Timestamp:1796832240,Open:"13.535",High:"13.566",Low:"13.530",Close:"13.565",Volume:26200,TradeSession:quotev1.TradeSession_NORMAL_TRADE}}
	for _,kind:=range []string{"bad-price","bad-range","negative-volume","unknown-session","wrong-session","duplicate","nil"}{
		b:=row();rows:=[]*quotev1.Candlestick{b}
		switch kind{
		case "bad-price":b.Open="invalid"
		case "bad-range":b.High="13.50"
		case "negative-volume":b.Volume=-1
		case "unknown-session":b.TradeSession=quotev1.TradeSession(99)
		case "wrong-session":b.TradeSession=quotev1.TradeSession_PRE_TRADE
		case "duplicate":rows=append(rows,row())
		case "nil":rows=append(rows,nil)
		}
		if _,err:=checkedVendorCandlesticks(rows,SessionIntraday,Period1m);err==nil{t.Fatalf("accepted %s",kind)}
	}
	if rows,err:=checkedVendorCandlesticks([]*quotev1.Candlestick{row()},SessionIntraday,Period1m);err!=nil||len(rows)!=1||rows[0].Close!=13.565{t.Fatalf("valid row rejected %+v %v",rows,err)}
}

func TestDailyCumulativeQuoteDoesNotRewind(t *testing.T){
	at:=time.Date(2026,12,9,11,4,0,0,tzNewYork).Unix()
	s:=newCandleSeriesState("MUU.US",MarketUS,Period1d,SessionIntraday,"USMain",nil)
	q:=NormalizedPushQuote{Time:at,LastDone:new(13.56),Open:new(13.2),High:new(13.6),Low:new(13.1),Volume:200,TradeSession:TradeSessionIntraday}
	s.mergeQuoteDay("realtime",q)
	if len(s.bars)!=1{t.Fatal("no first bar")}
	old:=q;old.Time--;old.Volume=100;old.LastDone=new(13.4)
	s.mergeQuoteDay("realtime",old)
	old.Time=at
	s.mergeQuoteDay("realtime",old)
	if s.bars[0].Close!=13.56||s.bars[0].Volume!=200{t.Fatal("daily bar rewound")}
	q.Time++;q.Volume=210;q.LastDone=new(13.58)
	s.mergeQuoteDay("realtime",q)
	if s.bars[0].Close!=13.58||s.bars[0].Volume!=210{t.Fatal("new cumulative quote not applied")}
}
