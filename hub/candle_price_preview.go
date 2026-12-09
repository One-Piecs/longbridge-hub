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
	if q.Market != MarketUS || q.Time <= 0 || q.LastDone == nil ||
		*q.LastDone <= 0 || math.IsNaN(*q.LastDone) || math.IsInf(*q.LastDone, 0) ||
		q.Time < now.Unix()-120 || q.Time > now.Unix()+2 {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	board := a.boards[q.Symbol]
	if canonicalSecurityBoard(board) != "USMain" {
		return nil
	}
	session := a.resolveSessionLocked(q.Market, board, q.TradeSession, q.Time)
	eventTime := time.Unix(q.Time, 0)
	if _, ok := CandlestickTime(q.Market, board, session, a.halfDays[q.Market], Period1m, q.Time); !ok {
		return nil // maintenance, unsupported or incorrectly tagged session
	}
	day := eventTime.In(tzNewYork).Format("2006-01-02")
	if session == TradeSessionOvernight {
		day = overnightBusinessDay(schedUS, eventTime)
	}
	cal, ok := a.calendars[q.Market]
	if !ok || now.Before(cal.fetchedAt) || !now.Before(cal.expiresAt) ||
		day < cal.from || day > cal.to {
		return nil
	}
	if _, ok := cal.tradingDays[day]; !ok {
		return nil
	}
	var out []CandlePricePreview
	for _, series := range a.series[q.Symbol] {
		if !isMinutePeriod(series.period) || !series.sessionAllowed(session) {
			continue
		}
		bucket, ok := CandlestickTime(q.Market, board, session, a.halfDays[q.Market], series.period, q.Time)
		if !ok {
			continue
		}
		// Do not rewind behind a newer trade-derived candle or event.
		tail := series.tails[session]
		if tail != nil && (bucket < tail.candle.Time ||
			(bucket == tail.candle.Time && tail.priceTimeKnown && q.Time <= tail.lastPriceTime)) {
			continue
		}
		out = append(out, CandlePricePreview{
			Symbol:q.Symbol, Period:series.period, Session:session, BarTime:bucket,
			EventTime:q.Time, Price:*q.LastDone, HasTradeActivity:q.CurrentVolume > 0,
		})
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
	h.broadcastProvisionalTargets(targets, map[string]any{
		"type":"candle_price_preview", "symbol":p.Symbol, "period":p.Period, "preview":p,
	})
}
