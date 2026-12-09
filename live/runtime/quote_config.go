package runtime

import (
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	hubconfig "github.com/One-Piecs/longbridge-hub/v3/internal/config"
)

func readQuotePolicy(env func(string) string) (hub.QuotePolicy, error) {
	return hubconfig.ReadQuotePolicy(env)
}
