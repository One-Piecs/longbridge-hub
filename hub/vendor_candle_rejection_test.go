package hub

import (
	"math"
	"strings"
	"testing"
)

func TestVendorCandleRejectionDetails(t *testing.T){
	valid:=NormalizedCandlestick{Time:123,Session:TradeSessionIntraday,Open:10,High:12,Low:9,Close:11,Volume:0}
	if !validAuditCandle(valid){t.Fatal("valid zero volume rejected")}
	for _,tc:=range []struct{name string;change func(*NormalizedCandlestick);want string}{
		{"zero placeholder",func(b *NormalizedCandlestick){b.Open=0;b.High=0;b.Low=0;b.Close=0},"zeroVolume=true allZeroOHLC=true reasons=invalid_open,invalid_high,invalid_low,invalid_close"},
		{"unknown session",func(b *NormalizedCandlestick){b.Session=TradeSessionUnknown},"reasons=unknown_session"},
		{"negative volume",func(b *NormalizedCandlestick){b.Volume=-1},"reasons=negative_volume"},
		{"invalid price",func(b *NormalizedCandlestick){b.Open=math.NaN()},"reasons=invalid_open"},
		{"invalid low",func(b *NormalizedCandlestick){b.Low=11},"reasons=low_above_body"},
		{"invalid high",func(b *NormalizedCandlestick){b.High=10},"reasons=high_below_body"},
		{"invalid timestamp",func(b *NormalizedCandlestick){b.Time=0},"reasons=invalid_timestamp"},
	}{
		t.Run(tc.name,func(t *testing.T){
			b:=valid;tc.change(&b)
			if validAuditCandle(b){t.Fatal("fixture unexpectedly valid")}
			msg:=vendorCandleRejection(17,b,SessionAll,Period5m,99)
			if !strings.Contains(msg,tc.want)||!strings.Contains(msg,"row=17")||!strings.Contains(msg,"rawSession=99"){t.Fatal(msg)}
		})
	}
	b:=valid;b.Session=TradeSessionPre
	msg:=vendorCandleRejection(0,b,SessionIntraday,Period5m,1)
	if !strings.Contains(msg,"reasons=session_mismatch"){t.Fatal(msg)}
}
