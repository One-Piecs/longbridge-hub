package hub

import (
	"context"
	"fmt"
	"strings"
)

// MarketCode identifies the supported equity markets.
type MarketCode string

const (
	MarketUS MarketCode = "US"
	MarketHK MarketCode = "HK"
	MarketCN MarketCode = "CN"
)

// Priority separates interactive/WS calls from background collector syncs.
type Priority string

const (
	PriorityHigh Priority = "high"
	PriorityLow  Priority = "low"
)

// SessionMode controls whether extended sessions are included on US feeds.
type SessionMode string

const (
	SessionIntraday SessionMode = "intraday"
	SessionAll      SessionMode = "all"
)

// AdjustMode controls candlestick corporate-action price adjustment.
type AdjustMode string

const (
	AdjustNone    AdjustMode = "none"
	AdjustForward AdjustMode = "forward"
)

// SubscribeChannel identifies a WebSocket streaming subscription channel.
type SubscribeChannel string

const (
	ChannelQuote   SubscribeChannel = "quote"
	ChannelDepth   SubscribeChannel = "depth"
	ChannelTrades  SubscribeChannel = "trades"
	ChannelBrokers SubscribeChannel = "brokers"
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

// CalcIndexKey identifies supported valuation and technical calc indexes.
type CalcIndexKey string

const (
	CalcLastDone              CalcIndexKey = "last_done"
	CalcChangeValue           CalcIndexKey = "change_value"
	CalcChangeRate            CalcIndexKey = "change_rate"
	CalcVolume                CalcIndexKey = "volume"
	CalcTurnover              CalcIndexKey = "turnover"
	CalcYtdChangeRate         CalcIndexKey = "ytd_change_rate"
	CalcTurnoverRate          CalcIndexKey = "turnover_rate"
	CalcTotalMarketValue      CalcIndexKey = "total_market_value"
	CalcCapitalFlow           CalcIndexKey = "capital_flow"
	CalcAmplitude             CalcIndexKey = "amplitude"
	CalcVolumeRatio           CalcIndexKey = "volume_ratio"
	CalcPeTtmRatio            CalcIndexKey = "pe_ttm_ratio"
	CalcPbRatio               CalcIndexKey = "pb_ratio"
	CalcDividendRatioTtm      CalcIndexKey = "dividend_ratio_ttm"
	CalcFiveDayChangeRate     CalcIndexKey = "five_day_change_rate"
	CalcTenDayChangeRate      CalcIndexKey = "ten_day_change_rate"
	CalcHalfYearChangeRate    CalcIndexKey = "half_year_change_rate"
	CalcFiveMinutesChangeRate CalcIndexKey = "five_minutes_change_rate"
)

// HubError represents an HTTP/WebSocket-mappable domain error.
type HubError struct {
	Status       int    `json:"-"`
	Code         string `json:"code"`
	Message      string `json:"message"`
	UpstreamCode *int   `json:"upstreamCode,omitzero"`
	cause        error
}

func NewHubError(status int, code, message string) *HubError {
	return &HubError{
		Status:  status,
		Code:    code,
		Message: message,
	}
}

func NewUpstreamHubError(status int, code, message string, upstreamCode int) *HubError {
	return &HubError{
		Status:       status,
		Code:         code,
		Message:      message,
		UpstreamCode: new(upstreamCode),
	}
}

func (e *HubError) Error() string {
	return e.Message
}

func (e *HubError) Unwrap() error {
	return e.cause
}

func (e *HubError) HasUpstreamCode(code int) bool {
	return e != nil && e.UpstreamCode != nil && *e.UpstreamCode == code
}

func (e *HubError) IsLimitZeroQuotaExceeded() bool {
	return e.HasUpstreamCode(301607) && containsCaseInsensitive(e.Message, "limit:0")
}

func containsCaseInsensitive(s, sub string) bool {
	return strings.Contains(strings.ToLower(s), strings.ToLower(sub))
}

func FormatUpstreamMessage(code int, msg string) string {
	if msg == "" {
		return fmt.Sprintf("longbridge error %d", code)
	}
	return msg
}

type NormalizedPrePostQuote struct {
	LastDone  *float64 `json:"lastDone"`
	Timestamp *string  `json:"timestamp"`
	Time      *int64   `json:"time"`
	Volume    int64    `json:"volume"`
	Turnover  *float64 `json:"turnover"`
	High      *float64 `json:"high"`
	Low       *float64 `json:"low"`
	PrevClose *float64 `json:"prevClose"`
}

type NormalizedQuote struct {
	Symbol          string                  `json:"symbol"`
	Market          MarketCode              `json:"market"`
	LastDone        *float64                `json:"lastDone"`
	PrevClose       *float64                `json:"prevClose"`
	Open            *float64                `json:"open"`
	High            *float64                `json:"high"`
	Low             *float64                `json:"low"`
	Timestamp       string                  `json:"timestamp"`
	Time            int64                   `json:"time"`
	Volume          int64                   `json:"volume"`
	Turnover        *float64                `json:"turnover"`
	TradeStatus     string                  `json:"tradeStatus"`
	PreMarketQuote  *NormalizedPrePostQuote `json:"preMarketQuote"`
	PostMarketQuote *NormalizedPrePostQuote `json:"postMarketQuote"`
	OvernightQuote  *NormalizedPrePostQuote `json:"overnightQuote"`
}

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

type NormalizedStaticInfo struct {
	Symbol            string     `json:"symbol"`
	Market            MarketCode `json:"market"`
	NameCn            string     `json:"nameCn"`
	NameEn            string     `json:"nameEn"`
	NameHk            string     `json:"nameHk"`
	Exchange          string     `json:"exchange"`
	Currency          string     `json:"currency"`
	LotSize           int32      `json:"lotSize"`
	TotalShares       int64      `json:"totalShares"`
	CirculatingShares int64      `json:"circulatingShares"`
	HkShares          int64      `json:"hkShares"`
	Eps               *float64   `json:"eps"`
	EpsTtm            *float64   `json:"epsTtm"`
	Bps               *float64   `json:"bps"`
	DividendYield     *float64   `json:"dividendYield"`
	Board             string     `json:"board"`
}

type NormalizedDepthLevel struct {
	Position int32    `json:"position"`
	Price    *float64 `json:"price"`
	Volume   int64    `json:"volume"`
	OrderNum int64    `json:"orderNum"`
}

type NormalizedDepth struct {
	Symbol    string                 `json:"symbol"`
	Market    MarketCode             `json:"market"`
	Asks      []NormalizedDepthLevel `json:"asks"`
	Bids      []NormalizedDepthLevel `json:"bids"`
	Timestamp string                 `json:"timestamp"`
}

type NormalizedBrokerLevel struct {
	Position  int32   `json:"position"`
	BrokerIds []int32 `json:"brokerIds"`
}

type NormalizedBrokers struct {
	Symbol     string                  `json:"symbol"`
	Market     MarketCode              `json:"market"`
	AskBrokers []NormalizedBrokerLevel `json:"askBrokers"`
	BidBrokers []NormalizedBrokerLevel `json:"bidBrokers"`
	Timestamp  string                  `json:"timestamp"`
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

type NormalizedIntradayLine struct {
	Time      int64    `json:"time"`
	Timestamp string   `json:"timestamp"`
	Price     float64  `json:"price"`
	Volume    int64    `json:"volume"`
	Turnover  *float64 `json:"turnover"`
	AvgPrice  *float64 `json:"avgPrice"`
}

type NormalizedCalcIndex struct {
	Symbol                string     `json:"symbol"`
	Market                MarketCode `json:"market"`
	LastDone              *float64   `json:"lastDone"`
	ChangeValue           *float64   `json:"changeValue"`
	ChangeRate            *float64   `json:"changeRate"`
	Volume                *int64     `json:"volume"`
	Turnover              *float64   `json:"turnover"`
	YtdChangeRate         *float64   `json:"ytdChangeRate"`
	TurnoverRate          *float64   `json:"turnoverRate"`
	TotalMarketValue      *float64   `json:"totalMarketValue"`
	CapitalFlow           *float64   `json:"capitalFlow"`
	Amplitude             *float64   `json:"amplitude"`
	VolumeRatio           *float64   `json:"volumeRatio"`
	PeTtmRatio            *float64   `json:"peTtmRatio"`
	PbRatio               *float64   `json:"pbRatio"`
	DividendRatioTtm      *float64   `json:"dividendRatioTtm"`
	FiveDayChangeRate     *float64   `json:"fiveDayChangeRate"`
	TenDayChangeRate      *float64   `json:"tenDayChangeRate"`
	HalfYearChangeRate    *float64   `json:"halfYearChangeRate"`
	FiveMinutesChangeRate *float64   `json:"fiveMinutesChangeRate"`
}

type NormalizedTradingSessionPeriod struct {
	BeginTime    string           `json:"beginTime"`
	EndTime      string           `json:"endTime"`
	TradeSession TradeSessionName `json:"tradeSession"`
}

type NormalizedTradingSession struct {
	Market   string                           `json:"market"`
	Sessions []NormalizedTradingSessionPeriod `json:"sessions"`
}

type NormalizedTradingDays struct {
	Market          MarketCode `json:"market"`
	TradingDays     []string   `json:"tradingDays"`
	HalfTradingDays []string   `json:"halfTradingDays"`
}

type UpstreamPackageInfo struct {
	Key         string `json:"key"`
	Name        string `json:"name"`
	Description string `json:"description"`
	StartAt     string `json:"startAt"`
	EndAt       string `json:"endAt"`
}

type UpstreamMeta struct {
	Ready      bool                  `json:"ready"`
	Status     string                `json:"status"`
	AuthMode   string                `json:"authMode"`
	Reason     string                `json:"reason,omitempty"`
	MemberID   *int64                `json:"memberId,omitzero"`
	QuoteLevel string                `json:"quoteLevel,omitempty"`
	Packages   []UpstreamPackageInfo `json:"packages"`
	// Epoch and Recovery* expose transport generation and reconnect progress so a
	// degraded upstream is never indistinguishable from READY.
	Epoch                   int64  `json:"epoch,omitzero"`
	RecoveryState           string `json:"recoveryState,omitempty"`
	RecoveryAttempts        int64  `json:"recoveryAttempts,omitzero"`
	RecoveryFailures        int64  `json:"recoveryFailures,omitzero"`
	RecoveryBarrierVerified bool   `json:"recoveryBarrierVerified,omitzero"`
	WireRequestCount        int64  `json:"wireRequestCount,omitzero"`
	// ResubscribeReverted counts channels unsubscribed because the subscription
	// was cancelled while a recovery round was already on the wire.
	ResubscribeReverted int64 `json:"resubscribeReverted,omitzero"`
}

// UpstreamListeners receives live upstream push events.
type UpstreamListeners struct {
	OnQuote       func(NormalizedPushQuote)
	OnCandlestick func(NormalizedPushCandlestick)
	OnCandlePricePreview func(CandlePricePreview)
	OnDepth       func(NormalizedDepth)
	OnTrades      func(symbol string, trades []NormalizedTrade)
	OnBrokers     func(NormalizedBrokers)
	// OnEpochChange reports a new transport generation after a reconnect. State
	// derived from the previous generation is not reusable and must be dropped.
	OnEpochChange func(epoch int64)
	// OnRecoveryState reports a recovery-state transition so reliable clients can
	// be told when transport recovery actually completed.
	OnRecoveryState func(state string)
}

// UpstreamQuoteClient abstracts Longbridge OpenAPI read-only quote calls.
type UpstreamQuoteClient interface {
	Meta(ctx context.Context) (UpstreamMeta, error)
	Quote(ctx context.Context, symbols []string) ([]NormalizedQuote, error)
	StaticInfo(ctx context.Context, symbols []string) ([]NormalizedStaticInfo, error)
	Candlesticks(ctx context.Context, symbol string, period PeriodKey, count int, adjust AdjustMode, session SessionMode) ([]NormalizedCandlestick, error)
	HistoryCandlesticksByDate(ctx context.Context, symbol string, period PeriodKey, adjust AdjustMode, start, end string, session SessionMode) ([]NormalizedCandlestick, error)
	HistoryCandlesticksByOffset(ctx context.Context, symbol string, period PeriodKey, adjust AdjustMode, forward bool, datetime string, count int, session SessionMode) ([]NormalizedCandlestick, error)
	Depth(ctx context.Context, symbol string) (NormalizedDepth, error)
	Trades(ctx context.Context, symbol string, count int) ([]NormalizedTrade, error)
	Intraday(ctx context.Context, symbol string, session SessionMode) ([]NormalizedIntradayLine, error)
	CalcIndexes(ctx context.Context, symbols []string, indexes []CalcIndexKey) ([]NormalizedCalcIndex, error)
	TradingSession(ctx context.Context) ([]NormalizedTradingSession, error)
	TradingDays(ctx context.Context, market MarketCode, begin, end string) (NormalizedTradingDays, error)
	Subscribe(ctx context.Context, symbols []string, channels []SubscribeChannel) error
	Unsubscribe(ctx context.Context, symbols []string, channels []SubscribeChannel) error
	SubscribeCandlesticks(ctx context.Context, symbol string, period PeriodKey, session SessionMode) ([]NormalizedCandlestick, error)
	UnsubscribeCandlesticks(ctx context.Context, symbol string, period PeriodKey) error
	SetListeners(listeners UpstreamListeners)
	Close() error
}

// NormalizedNewsItem represents a stock news item returned by Longbridge OpenAPI.
type NormalizedNewsItem struct {
	ID            string `json:"id"`
	Title         string `json:"title"`
	Description   string `json:"description,omitempty"`
	URL           string `json:"url"`
	PublishedAt   int64  `json:"publishedAt"`
	CommentsCount int32  `json:"commentsCount,omitempty"`
	LikesCount    int32  `json:"likesCount,omitempty"`
	SharesCount   int32  `json:"sharesCount,omitempty"`
}

// UpstreamNewsClient is an optional capability for upstreams that serve stock news.
type UpstreamNewsClient interface {
	News(ctx context.Context, symbol, language string) ([]NormalizedNewsItem, error)
}
