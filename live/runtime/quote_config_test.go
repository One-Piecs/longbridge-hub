package runtime

import (
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

func TestQuotePolicyConfig(t *testing.T) {
	env := map[string]string{}
	get := func(k string) string { return env[k] }
	p, e := readQuotePolicy(get)
	if e != nil || p != hub.DefaultQuotePolicy() {
		t.Fatal(p, e)
	}
	env["LB_HUB_QUOTE_REQUESTS"] = "0"
	env["LB_HUB_EVENT_STARTS"] = "0"
	env["LB_HUB_EVENT_LIFETIME"] = "30s"
	p, e = readQuotePolicy(get)
	if e != nil || p.PullsPerWindow != 0 || p.StreamStartsPerWindow != 0 || p.StreamLifetime != 30*time.Second {
		t.Fatal(p, e)
	}
	for _, tc := range []struct{ k, v string }{{"LB_HUB_QUOTE_SYMBOLS", "0"}, {"LB_HUB_QUOTE_REQUESTS", "-1"}, {"LB_HUB_EVENT_CONCURRENT", "481"}, {"LB_HUB_QUOTE_WINDOW", "0s"}} {
		before := env[tc.k]
		env[tc.k] = tc.v
		if _, e := readQuotePolicy(get); e == nil {
			t.Fatal(tc)
		}
		env[tc.k] = before
	}
}
