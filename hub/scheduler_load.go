package hub

import "time"

type schedulerLoad struct {
	quoteDue, quoteMissing, candleDue int
	quoteAge, candleAge int64
}

func(h *SubscriptionHub)candleAuditEligibleLocked(key string,sub *candleSubEntry)bool{
	if !h.unifiedUSSessions || sub.refCount<=0 || sub.bootstrap!=nil || sub.session!=SessionAll ||
		MustDetectMarket(sub.symbol)!=MarketUS || !isMinutePeriod(sub.period){return false}
	live:=h.liveCandles[key]
	return live!=nil&&!live.uncertain
}

func candleAuditDue(sub *candleSubEntry,now time.Time)bool{
	delay:=candleAuditIdleInterval
	if !sub.lastActivity.IsZero()&&now.Sub(sub.lastActivity)<2*candleAuditIdleInterval{delay=candleAuditActiveInterval}
	return sub.lastAudit.IsZero()||now.Sub(sub.lastAudit)>=delay
}

// Caller holds h.mu. Unattempted entries are counted as due, not assigned
// an invented age. The age metrics refer only to actual request attempts.
func(h *SubscriptionHub)schedulerLoadLocked(now time.Time)schedulerLoad{
	var load schedulerLoad
	for _,sub:=range h.marketSubs{
		if sub.channel!=ChannelQuote||sub.refCount<=0{continue}
		if h.liveQuotes[sub.symbol]==nil{load.quoteMissing++}
		if !sub.quoteRefreshing&&(sub.lastQuoteAttempt.IsZero()||now.Sub(sub.lastQuoteAttempt)>=h.quoteRefreshInterval){load.quoteDue++}
		if !sub.lastQuoteAttempt.IsZero(){load.quoteAge=max(load.quoteAge,now.Sub(sub.lastQuoteAttempt).Milliseconds())}
	}
	for key,sub:=range h.candleSubs{
		if !h.candleAuditEligibleLocked(key,sub){continue}
		if candleAuditDue(sub,now){load.candleDue++}
		if !sub.lastAudit.IsZero(){load.candleAge=max(load.candleAge,now.Sub(sub.lastAudit).Milliseconds())}
	}
	return load
}
