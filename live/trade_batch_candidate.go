package main

import(
	"math"
	"time"
	"github.com/longbridge/openapi-go/quote"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/realtime"
)

// Conversion only. No subscription or callback is installed. Trade timestamps
// are seconds in the pinned SDK; batch sequence is not an execution ID.
func candidateTradeBatch(p *quote.PushTrade,received time.Time)(realtime.TradeBatch,error){
	var out realtime.TradeBatch
	if p==nil||p.Sequence<=0||len(p.Trade)==0||len(p.Trade)>realtime.MaxBatchTrades{return out,hub.ErrInvalid}
	s,e:=hub.Normalize(p.Symbol);if e!=nil{return out,e}
	out=realtime.TradeBatch{Symbol:s,Sequence:p.Sequence,ReceivedAt:received.UnixMilli(),Trades:make([]realtime.BatchTrade,0,len(p.Trade))}
	for _,t:=range p.Trade{
		if t==nil||t.Timestamp<=0||t.Timestamp>math.MaxInt64/1000{return realtime.TradeBatch{},hub.ErrInvalid}
		session:=""
		switch t.TradeSession{
		case quote.TradeSessionNormal:session="regular"
		case quote.TradeSessionPreTrade:session="pre"
		case quote.TradeSessionPostTrade:session="post"
		case quote.TradeSessionOvernight:session="overnight"
		default:return realtime.TradeBatch{},hub.ErrUnsupported
		}
		out.Trades=append(out.Trades,realtime.BatchTrade{EventAt:t.Timestamp*1000,Price:t.Price,Size:t.Volume,TradeType:t.TradeType,Session:session,Direction:t.Direction})
	}
	return out,nil
}
