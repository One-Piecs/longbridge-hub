package runtime

import (
	"fmt"
	"github.com/One-Piecs/longbridge-hub/v3/internal/diagnostics"
	"io"
)

const doctorSchemaVersion = diagnostics.MarketSchemaVersion

func doctor(getenv func(string) string, out io.Writer) error {
	token, id := getenv("LB_HUB_TOKEN"), getenv("LB_CLIENT_ID")
	if len(token) < 16 {
		return fmt.Errorf("require LB_HUB_TOKEN of at least 16 characters")
	}
	if id != "" && !validOAuthClientID(id) {
		return fmt.Errorf("invalid LB_CLIENT_ID")
	}
	proxy, err := readUpstreamProxy(getenv)
	if err != nil {
		return err
	}
	lan, err := readLAN(getenv)
	if err != nil {
		return err
	}
	if _, err := readQuotePolicy(getenv); err != nil {
		return err
	}
	pc, err := readPersistenceConfig(getenv, token)
	if err != nil {
		return err
	}
	mc, err := readMinuteRefresh(getenv, pc)
	if err != nil {
		return err
	}
	r := diagnostics.Report{LANConfigured: lan != nil, UpstreamProxyConfigured: proxy != nil, ClientIDConfigured: id != "", MinuteRefreshConfigured: len(mc.Targets) > 0, Mode: "offline_preflight", Persistence: pc.enabled, Database: "disabled", ExpectedSchema: doctorSchemaVersion}

	return diagnostics.CheckMarket(getenv("LB_HUB_DATA"), r, out)
}
