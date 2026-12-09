//go:build hub_native_sdk

package longbridge

import (
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/longbridge/openapi-go/quote"
)

func attachNativeQuoteFields(v *quote.PushQuote, dst *hub.DesktopQuoteFields) {
	dst.Native = v.HubCandleFields
	dst.CurrentVolume = v.HubCurrentVolume
	dst.CurrentTurnover = v.HubCurrentTurnover
	dst.Tag = v.HubQuoteTag
}
