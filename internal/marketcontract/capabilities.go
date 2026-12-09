package marketcontract

// Capability advertisements describe implemented, configured operations,
// not observed provider entitlements, storage health or market coverage.
const MarketSchemaVersion = 6
const RevisionProtocol = "lbh.revisions.v1"
const CapabilityContract = "lbh.capabilities.v1"
const APIMajor = 3

type HistoryCapabilities struct {
	Protocol       int    `json:"protocol"`
	Mode           string `json:"mode"`
	Source         string `json:"source"`
	Basis          string `json:"basis"`
	Snapshot       bool   `json:"snapshot"`
	RevisionHTTP   bool   `json:"revision_http"`
	RevisionWS     bool   `json:"revision_ws"`
	Factors        bool   `json:"factors"`
	ExplicitSync   bool   `json:"explicit_sync"`
	SyncScopeGuard bool   `json:"sync_scope_guard"`
	LocalQuota     bool   `json:"local_quota"`
	ProviderStatus string `json:"provider_status"`
	MinuteMaxDays  int    `json:"minute_max_days"`
	NativeMaxDays  int    `json:"native_max_days"`
	SyncMaxDays    int    `json:"sync_max_days"`
}

func DescribeHistory(id Identity, sync, factors, quota bool) HistoryCapabilities {
	mode := "cache_only"
	if sync {
		mode = "explicit_sync"
	}
	return HistoryCapabilities{Protocol: APIMajor, Mode: mode, Source: id.Source, Basis: id.Basis, Snapshot: true, RevisionHTTP: true, RevisionWS: true, Factors: factors, ExplicitSync: sync, SyncScopeGuard: true, LocalQuota: quota, ProviderStatus: "unknown", MinuteMaxDays: int(MaxSpanMS / 86400000), NativeMaxDays: int(MaxDailySnapshotSpanMS / 86400000), SyncMaxDays: int(MaxSpanMS / 86400000)}
}

type DeploymentCapabilities struct {
	Contract                    string   `json:"contract"`
	APIMajor                    int      `json:"api_major"`
	Channel                     string   `json:"channel"`
	Mode                        string   `json:"mode"`
	Persistence                 bool     `json:"persistence"`
	SchemaVersion               int      `json:"schema_version"`
	HistoryBasis                string   `json:"history_basis"`
	RevisionProtocol            string   `json:"revision_protocol"`
	Routes                      []string `json:"routes"`
	MinuteMaxDays               int      `json:"minute_max_days"`
	NativeMaxDays               int      `json:"native_max_days"`
	V2DropIn                    bool     `json:"v2_drop_in"`
	ProviderPermissionsVerified bool     `json:"provider_permissions_verified"`
	CoverageCertified           bool     `json:"coverage_certified"`
	ConfirmedBarsCertified      bool     `json:"confirmed_bars_certified"`
	ProductionReady             bool     `json:"production_ready"`
	AutomaticFallback           bool     `json:"automatic_fallback"`
}

// DescribeDeployment explicitly distinguishes transport-specific routes.
// Native does not advertise HTTP-only unguarded provider count history.
func DescribeDeployment(transport string, running, persistent, factors bool, basis string) DeploymentCapabilities {
	v := DeploymentCapabilities{Contract: CapabilityContract, APIMajor: APIMajor, Channel: "alpha", Mode: "live", Routes: []string{}}
	if transport == "native" {
		v.Mode = "native"
	}
	if !running {
		return v
	}
	v.Routes = append(v.Routes, "quote")
	if transport == "native" {
		v.Routes = append(v.Routes, "quote_native")
	} else {
		v.Routes = append(v.Routes, "quote_sse")
	}
	v.Routes = append(v.Routes, "quote_budget")
	if persistent {
		v.Persistence = true
		v.SchemaVersion = MarketSchemaVersion
		v.HistoryBasis = basis
		v.RevisionProtocol = RevisionProtocol
		v.MinuteMaxDays = int(MaxSpanMS / 86400000)
		v.NativeMaxDays = int(MaxDailySnapshotSpanMS / 86400000)
		v.Routes = append(v.Routes, "cache_history", "explicit_sync", "pinned_snapshot", "revision_poll")
		if transport == "native" {
			v.Routes = append(v.Routes, "revision_native")
		} else {
			v.Routes = append(v.Routes, "revision_sse", "revision_ws")
		}
		v.Routes = append(v.Routes, "cache_v3_date")
		if factors {
			v.Routes = append(v.Routes, "registered_factors")
		}
	} else if transport != "native" {
		v.Routes = append(v.Routes, "provider_kline")
	}
	return v
}
