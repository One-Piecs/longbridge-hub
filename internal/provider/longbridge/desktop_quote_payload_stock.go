//go:build !hub_native_sdk

package longbridge

import (
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/longbridge/openapi-go/quote"
)

func attachNativeQuoteFields(_ *quote.PushQuote, _ *hub.DesktopQuoteFields) {}
