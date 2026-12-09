package runtime

import (
	"encoding/json"
	"io"
	"reflect"

	"github.com/longbridge/openapi-go/quote"
	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
)

// This examines compiled types only. An SDK method or protobuf command is
// not evidence of server support, entitlement, completeness or provenance.
type candleSDKAudit struct {
	Mode                   string `json:"mode"`
	QuoteCallback          bool   `json:"quote_callback"`
	TradeCallback          bool   `json:"trade_callback"`
	HistoryByDate          bool   `json:"history_by_date"`
	CandleSubscribeMethod  bool   `json:"candle_subscribe_method"`
	CandleCallback         bool   `json:"candle_callback"`
	Command105Defined      bool   `json:"command_105_defined"`
	PushCandleMessage      bool   `json:"push_candle_message"`
	CandleSubscriptionType bool   `json:"candle_subscription_type"`
	NativePushEnabled      bool   `json:"native_push_enabled"`
	ProviderChecked        bool   `json:"provider_checked"`
	ProviderRequests       int    `json:"provider_requests"`
}

func inspectCandleSDK() candleSDKAudit {
	t := reflect.TypeOf((*quote.QuoteContext)(nil))
	method := func(name string) bool { _, ok := t.MethodByName(name); return ok }
	_, cmd := quotev1.Command_name[105]
	sub := false
	for _, name := range quotev1.SubType_name {
		if name == "CANDLESTICK" || name == "CANDLESTICKS" {
			sub = true
		}
	}
	return candleSDKAudit{
		Mode:          "compiled_sdk_surface_only",
		QuoteCallback: method("OnQuote"), TradeCallback: method("OnTrade"),
		HistoryByDate:          method("HistoryCandlesticksByDate"),
		CandleSubscribeMethod:  method("SubscribeCandlesticks"),
		CandleCallback:         method("OnCandlestick"),
		Command105Defined:      cmd,
		PushCandleMessage:      quotev1.File_quote_api_proto.Messages().ByName("PushCandlestick") != nil,
		CandleSubscriptionType: sub,
		// Neither a native adapter nor a raw protocol probe is mounted.
		NativePushEnabled: false, ProviderChecked: false, ProviderRequests: 0,
	}
}

func writeCandleSDKAudit(w io.Writer) error {
	return json.NewEncoder(w).Encode(inspectCandleSDK())
}
