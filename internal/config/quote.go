package config

import (
	"fmt"
	"strconv"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

// Parse before OAuth/SDK initialization.
func ReadQuotePolicy(env func(string) string) (hub.QuotePolicy, error) {
	p := hub.DefaultQuotePolicy()
	for _, v := range []struct {
		key    string
		dst    *int
		lo, hi int
	}{
		{"LB_HUB_QUOTE_SYMBOLS", &p.MaxSymbols, 1, 500},
		{"LB_HUB_QUOTE_REQUESTS", &p.PullsPerWindow, 0, 1000},
		{"LB_HUB_QUOTE_CONCURRENT", &p.ConcurrentPulls, 1, 32},
		{"LB_HUB_EVENT_STARTS", &p.StreamStartsPerWindow, 0, 1000},
		{"LB_HUB_EVENT_CONCURRENT", &p.ConcurrentStreams, 1, 480},
	} {
		if s := env(v.key); s != "" {
			n, e := strconv.Atoi(s)
			if e != nil || n < v.lo || n > v.hi {
				return p, fmt.Errorf("invalid %s", v.key)
			}
			*v.dst = n
		}
	}
	for _, v := range []struct {
		key string
		dst *time.Duration
	}{
		{"LB_HUB_QUOTE_WINDOW", &p.Window}, {"LB_HUB_EVENT_LIFETIME", &p.StreamLifetime},
	} {
		if s := env(v.key); s != "" {
			d, e := time.ParseDuration(s)
			if e != nil || d < time.Second || d > time.Hour {
				return p, fmt.Errorf("invalid %s", v.key)
			}
			*v.dst = d
		}
	}
	return p, nil
}
