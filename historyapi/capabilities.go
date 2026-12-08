package historyapi

import "net/http"

// This describes configured routes, not observed storage health, provider
// entitlements, factor availability, freshness or coverage. No I/O occurs.
type Capabilities struct {
	Protocol int `json:"protocol"`
	Mode string `json:"mode"`
	Source string `json:"source"`
	Basis string `json:"basis"`
	Snapshot bool `json:"snapshot"`
	RevisionHTTP bool `json:"revision_http"`
	RevisionWS bool `json:"revision_ws"`
	Factors bool `json:"factors"`
	ExplicitSync bool `json:"explicit_sync"`
	SyncScopeGuard bool `json:"sync_scope_guard"`
	LocalQuota bool `json:"local_quota"`
	ProviderStatus string `json:"provider_status"`
	MinuteMaxDays int `json:"minute_max_days"`
	NativeMaxDays int `json:"native_max_days"`
	SyncMaxDays int `json:"sync_max_days"`
}

func capabilityHandler(c Config,syncEnabled,factorsEnabled,quotaEnabled bool)http.HandlerFunc{
	return func(w http.ResponseWriter,r *http.Request){
		if r.URL.RawQuery!=""{fail(w,400,"invalid_request");return}
		mode:="cache_only"
		if syncEnabled{mode="explicit_sync"}
		send(w,200,Capabilities{Protocol:3,Mode:mode,Source:c.Source,Basis:c.Basis,
			Snapshot:true,RevisionHTTP:true,RevisionWS:true,Factors:factorsEnabled,
			ExplicitSync:syncEnabled,SyncScopeGuard:true,LocalQuota:quotaEnabled,ProviderStatus:"unknown",
			MinuteMaxDays:31,NativeMaxDays:730,SyncMaxDays:31})
	}
}
