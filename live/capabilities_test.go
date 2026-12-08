package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestCapabilities(t *testing.T) {
	for _, persistent := range []bool{false,true} {
		next := http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){ w.WriteHeader(204) })
		h := withCapabilities(next,"private-test-token",persistent)
		for _, tc := range []struct{ method,path,auth string; code int }{
			{"GET","/v3/capabilities","",401},
			{"GET","/v3/capabilities","Bearer wrong",401},
			{"POST","/v3/capabilities","Bearer private-test-token",405},
			{"GET","/health","",204},
			{"GET","/v3/capabilities","Bearer private-test-token",200},
		} {
			r := httptest.NewRequest(tc.method,tc.path,nil)
			r.Header.Set("Authorization",tc.auth)
			w := httptest.NewRecorder()
			h.ServeHTTP(w,r)
			if w.Code != tc.code { t.Fatalf("%s %s: %d",tc.method,tc.path,w.Code) }
			if tc.code != 200 { continue }
			var v map[string]any
			if err := json.Unmarshal(w.Body.Bytes(),&v); err != nil { t.Fatal(err) }
			if v["contract"] != "lbh.capabilities.v1" || v["persistence"] != persistent || v["production_ready"] != false || v["v2_drop_in"] != false { t.Fatal(v) }
			if persistent && (v["history_basis"] != "date-v1" || v["revision_protocol"] != "lbh.revisions.v1" || v["schema_version"] != float64(6)) { t.Fatal(v) }
			if !persistent && (v["history_basis"] != "" || v["schema_version"] != float64(0)) { t.Fatal(v) }
		}
	}
}
