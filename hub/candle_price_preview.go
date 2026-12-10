package hub

import (
	"math"
	"time"
)

// CandlePricePreview is a quote-derived display hint, not a candle or a
// revision. It has no volume, open, high, low, or finality assertion.
type CandlePricePreview struct {
	Symbol string `json:"symbol"`
	Period PeriodKey `json:"period"`
	Session TradeSessionName `json:"session"`
	BarTime int64 `json:"barTime"`
	EventTime int64 `json:"eventTime"`
	Price float64 `json:"price"`
	HasTradeActivity bool `json:"hasTradeActivity"`
}

// quotePricePreviews computes the same bucket for every chart client. It is
// deliberately independent of the trade aggregator's overnight synthesis
// opt-in: a price observation must not be confused with a verified trade tape.
func (a *candlestickAggregator) quotePricePreviews(q NormalizedPushQuote, now time.Time) []CandlePricePreview {
	note:=func(reason string,period PeriodKey,tailAt int64){
		if traceMarketEnabled(q.Symbol,period){traceMarket(marketTraceRow{Kind:"preview_decision",Symbol:q.Symbol,Period:period,EventAt:q.Time,Reason:reason,TailEventAt:tailAt,Quote:&q})}
	}
	if q.Market != MarketUS || q.Time <= 0 || q.LastDone == nil ||
		*q.LastDone <= 0 || math.IsNaN(*q.LastDone) || math.IsInf(*q.LastDone, 0) ||
		q.Time < now.Unix()-120 || q.Time > now.Unix()+2 {
		note("invalid_or_stale_quote","",0)
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	board := a.boards[q.Symbol]
	if canonicalSecurityBoard(board) != "USMain" {
		note("board","",0)
		return nil
	}
	session := a.resolveSessionLocked(q.Market, board, q.TradeSession, q.Time)
	eventTime := time.Unix(q.Time, 0)
	if _, ok := CandlestickTime(q.Market, board, session, a.halfDays[q.Market], Period1m, q.Time); !ok {
		note("session_or_maintenance","",0)
		return nil // maintenance, unsupported or incorrectly tagged session
	}
	day := eventTime.In(tzNewYork).Format("2006-01-02")
	if session == TradeSessionOvernight {
		day = overnightBusinessDay(schedUS, eventTime)
	}
	cal, ok := a.calendars[q.Market]
	if !ok || now.Before(cal.fetchedAt) || !now.Before(cal.expiresAt) ||
		day < cal.from || day > cal.to {
		note("calendar_missing_stale_or_out_of_range","",0)
		return nil
	}
	if _, ok := cal.tradingDays[day]; !ok {
		note("non_trading_day","",0)
		return nil
	}
	var out []CandlePricePreview
	if len(a.series[q.Symbol])==0{note("no_series","",0)}
	for _, series := range a.series[q.Symbol] {
		if !isMinutePeriod(series.period) || !series.sessionAllowed(session) {
			note("period_or_session_filter",series.period,0)
			continue
		}
		bucket, ok := CandlestickTime(q.Market, board, session, a.halfDays[q.Market], series.period, q.Time)
		if !ok {
			note("no_bucket",series.period,0)
			continue
		}
		// Same policy as the reviewed production fix: do not suppress
		// distinct display prices solely because timestamps share a second.
		tail := series.tails[session]
		if tail != nil && (bucket < tail.candle.Time ||
			(bucket == tail.candle.Time && tail.priceTimeKnown &&
				(q.Time < tail.lastPriceTime ||
					(q.Time == tail.lastPriceTime && *q.LastDone == tail.candle.Close)))) {
			note("trade_watermark",series.period,tail.lastPriceTime)
			continue
		}
		prev := series.pricePreviews[session]
		if prev.EventTime > q.Time || (prev.EventTime == q.Time &&
			prev.BarTime == bucket && prev.Price == *q.LastDone && prev.HasTradeActivity == (q.CurrentVolume > 0)) {
			note("preview_watermark",series.period,prev.EventTime)
			continue
		}
		if series.pricePreviews == nil {
			series.pricePreviews = make(map[TradeSessionName]CandlePricePreview)
		}
		note("generated",series.period,0)
		preview := CandlePricePreview{
			Symbol:q.Symbol, Period:series.period, Session:session, BarTime:bucket,
			EventTime:q.Time, Price:*q.LastDone, HasTradeActivity:q.CurrentVolume > 0,
		}
		series.pricePreviews[session] = preview
		out = append(out, preview)
	}
	return out
}

func (h *SubscriptionHub) handleCandlePricePreview(p CandlePricePreview) {
	if !h.unifiedUSSessions {
		return
	}
	key := p.Symbol + ":" + string(p.Period)
	h.mu.Lock()
	if sub := h.candleSubs[key]; sub != nil {
		sub.lastActivity = h.now()
	}
	targets := h.matchingClientsLocked(func(c *ClientSession) bool {
		requested, ok := c.candleKeys[key]
		return c.Reliable && ok && c.candlePending[key] == nil && candleSessionMatches(requested, p.Session)
	})
	h.mu.Unlock()
	traceMarket(marketTraceRow{Kind:"preview_route",Symbol:p.Symbol,Period:p.Period,Preview:&p,Targets:len(targets)})
	h.broadcastProvisionalTargets(targets, map[string]any{
		"type":"candle_price_preview", "symbol":p.Symbol, "period":p.Period, "preview":p,
	})
}
