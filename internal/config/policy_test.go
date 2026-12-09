package config

import (
	"testing"
	"time"
)

func TestHistoryPolicyWithoutTransportTypes(t *testing.T) {
	env := map[string]string{"LB_HUB_PERSIST": "1", "LB_HUB_PERSIST_ALLOWED": "1", "LB_HUB_DATA_SCOPE": "fixture"}
	get := func(k string) string { return env[k] }
	p, e := ReadHistoryPolicy(get, "fixture-reader-token")
	if e != nil || !p.Enabled || p.Source != "longbridge" || p.Scope != "fixture" || p.Basis != HistoryBasis || p.Guard.MaxRequests != 6 || p.Guard.Window != 30*time.Second {
		t.Fatal(p, e)
	}
	env["LB_HUB_FACTOR_IMPORT_ALLOWED"] = "1"
	env["LB_HUB_FACTOR_SOURCE"] = "fixture"
	env["LB_HUB_FACTOR_ADMIN_TOKEN"] = "fixture-reader-token"
	if _, e = ReadHistoryPolicy(get, "fixture-reader-token"); e == nil {
		t.Fatal("shared credential admitted")
	}
	env["LB_HUB_FACTOR_ADMIN_TOKEN"] = "fixture-admin-token-32-characters"
	if _, e = ReadHistoryPolicy(get, "fixture-reader-token"); e != nil {
		t.Fatal(e)
	}
	env["LB_HUB_PERSIST_ALLOWED"] = "0"
	if _, e = ReadHistoryPolicy(get, "fixture-reader-token"); e == nil {
		t.Fatal("retention without permit")
	}
}
