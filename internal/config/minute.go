package config

import (
	"fmt"
	"github.com/One-Piecs/longbridge-hub/v3/calendar"
	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
	"strconv"
	"strings"
	"time"
)

func ReadMinuteRefresh(env func(string) string, pc HistoryPolicy) (historysync.MinuteRunnerConfig, error) {
	var c historysync.MinuteRunnerConfig
	switch env(minuteRefreshKeys[0]) {
	case "", "0":
		for _, k := range minuteRefreshKeys[1:] {
			if env(k) != "" {
				return c, fmt.Errorf("minute refresh parameters require explicit opt-in")
			}
		}
		return c, nil
	case "1":
	default:
		return c, fmt.Errorf("invalid minute refresh opt-in")
	}
	if !pc.Enabled {
		return c, fmt.Errorf("minute refresh requires persistent history")
	}
	symbols := strings.Split(env(minuteRefreshKeys[1]), ",")
	version := env(minuteRefreshKeys[2])
	interval, e1 := time.ParseDuration(env(minuteRefreshKeys[3]))
	batches, e2 := strconv.Atoi(env(minuteRefreshKeys[4]))
	if len(symbols) > 8 || len(symbols) > pc.Guard.MaxSymbols || version == "" || e1 != nil || e2 != nil || interval < 15*time.Second || interval > 5*time.Minute || batches < 1 || batches > 120 {
		return c, fmt.Errorf("invalid explicit minute refresh limits")
	}
	seen := map[string]bool{}
	for _, raw := range symbols {
		s, e := hub.Normalize(raw)
		if e != nil || seen[s] {
			return c, fmt.Errorf("invalid or duplicate minute refresh symbol")
		}
		cal, e := calendar.BundledDiagnostic(s, version)
		if e != nil {
			return c, fmt.Errorf("minute refresh calendar version unavailable")
		}
		seen[s] = true
		c.Targets = append(c.Targets, historysync.MinuteRefreshTarget{Dataset: storage.Dataset{Symbol: s, Period: "1m", Session: "regular", Adjustment: "none", Source: pc.Source, Scope: pc.Scope, Basis: pc.Basis}, Calendar: cal})
	}
	switch env("LB_HUB_MINUTE_REPAIR") {
	case "", "0":
	case "1":
		c.RepairGaps = true
	default:
		return c, fmt.Errorf("invalid minute repair opt-in")
	}
	c.Interval, c.MaxBatches = interval, batches
	return c, nil
}
