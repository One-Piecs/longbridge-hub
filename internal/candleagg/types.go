// Ported from longbridge-hub V2 c823e8e82ad5f812e193132d989f9336b4bc1c2d.
// Keep the original aggregation behavior until parity fixtures justify changes.
package candleagg

// MarketCode identifies the supported equity markets.
type MarketCode string

const (
	MarketUS MarketCode = "US"
	MarketHK MarketCode = "HK"
	MarketCN MarketCode = "CN"
)

// SessionMode controls whether extended sessions are included on US feeds.
type SessionMode string

const (
	SessionIntraday SessionMode = "intraday"
	SessionAll      SessionMode = "all"
)

// PeriodKey identifies canonical candlestick intervals supported by the hub.
type PeriodKey string

const (
	Period1m  PeriodKey = "1m"
	Period2m  PeriodKey = "2m"
	Period3m  PeriodKey = "3m"
	Period5m  PeriodKey = "5m"
	Period10m PeriodKey = "10m"
	Period15m PeriodKey = "15m"
	Period20m PeriodKey = "20m"
	Period30m PeriodKey = "30m"
	Period45m PeriodKey = "45m"
	Period1h  PeriodKey = "1h"
	Period2h  PeriodKey = "2h"
	Period3h  PeriodKey = "3h"
	Period4h  PeriodKey = "4h"
	Period1d  PeriodKey = "1d"
	Period1w  PeriodKey = "1w"
	Period1M  PeriodKey = "1M"
	Period1Q  PeriodKey = "1Q"
	Period1y  PeriodKey = "1y"
)

// TradeSessionName identifies normalized trading session labels.
type TradeSessionName string

const (
	TradeSessionUnknown   TradeSessionName = "Unknown"
	TradeSessionIntraday  TradeSessionName = "Intraday"
	TradeSessionPre       TradeSessionName = "Pre"
	TradeSessionPost      TradeSessionName = "Post"
	TradeSessionOvernight TradeSessionName = "Overnight"
)

type NormalizedPushQuote struct {
	Symbol          string           `json:"symbol"`
	Market          MarketCode       `json:"market"`
	LastDone        *float64         `json:"lastDone"`
	Open            *float64         `json:"open"`
	High            *float64         `json:"high"`
	Low             *float64         `json:"low"`
	Timestamp       string           `json:"timestamp"`
	Time            int64            `json:"time"`
	Volume          int64            `json:"volume"`
	Turnover        *float64         `json:"turnover"`
	TradeStatus     string           `json:"tradeStatus"`
	TradeSession    TradeSessionName `json:"tradeSession"`
	CurrentVolume   int64            `json:"currentVolume"`
	CurrentTurnover *float64         `json:"currentTurnover"`
}

// CandleQuality marks row-level finality. PROVISIONAL rows may still be
// revised; CONFIRMED means the hub finished synthesizing the bar (never
// VERIFIED against durable history).
type CandleQuality string

const (
	CandleQualityProvisional CandleQuality = "PROVISIONAL"
	CandleQualityConfirmed   CandleQuality = "CONFIRMED"
)

type NormalizedCandlestick struct {
	Time      int64            `json:"time"`
	Timestamp string           `json:"timestamp"`
	Open      float64          `json:"open"`
	High      float64          `json:"high"`
	Low       float64          `json:"low"`
	Close     float64          `json:"close"`
	Volume    int64            `json:"volume"`
	Turnover  *float64         `json:"turnover"`
	Session   TradeSessionName `json:"session"`
	// Revision starts at 0 and increments on late modifications of the same
	// bar identity. Omitempty keeps legacy wire bytes unchanged for old rows.
	Revision   int64         `json:"revision,omitempty"`
	ObservedAt string        `json:"observedAt,omitempty"`
	Quality    CandleQuality `json:"quality,omitempty"`
	// Ambiguous records replay/dedup uncertainty that prevents treating the
	// row as clean; not serialized on the legacy protocol.
	Ambiguous bool `json:"-"`
}

// CandleGap bounds the interval a series could not verify. From is the last bar
// the hub still considers clean; To is the first observation that could not be
// reconciled, or 0 when the boundary is unknown (e.g. ingress overflow).
type CandleGap struct {
	From   int64  `json:"from"`
	To     int64  `json:"to"`
	Reason string `json:"reason"`
}

type NormalizedPushCandlestick struct {
	Symbol      string                `json:"symbol"`
	Market      MarketCode            `json:"market"`
	Period      PeriodKey             `json:"period"`
	IsConfirmed bool                  `json:"isConfirmed"`
	Candlestick NormalizedCandlestick `json:"candlestick"`
	Gap         *CandleGap            `json:"gap,omitempty"`
}

type NormalizedTrade struct {
	Price        float64          `json:"price"`
	Volume       int64            `json:"volume"`
	Timestamp    string           `json:"timestamp"`
	Time         int64            `json:"time"`
	TradeType    string           `json:"tradeType"`
	Direction    string           `json:"direction"`
	TradeSession TradeSessionName `json:"tradeSession"`
}
