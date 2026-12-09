package runtime

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestLocalPermissionCLI(t *testing.T) {
	token := "fixture-private-token-123"
	for _, tc := range []struct {
		body string
		code int
	}{
		{`{"status":"running","permissions":{"state":"profile_reported","source":"sdk_raw_profile","observed_at":"2026-12-09T00:00:00Z","packages":[],"markets":[]}}`, 0},
		{`{"status":"auth_required","permissions":{"state":"auth_required","source":"none","packages":[],"markets":[]}}`, 2},
		{`{"status":"running","permissions":{"state":"profile_reported","source":"none","packages":[],"markets":[]}}`, 1},
		{`{"status":"running","permissions":{"state":"unknown","source":"none","market_data_verified":true,"packages":[],"markets":[]}}`, 1},
		{`{"status":"running"}`, 1},
	} {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != "GET" || r.URL.RequestURI() != "/health?permissions=1" || r.Header.Get("Authorization") != "Bearer "+token {
				t.Error("unexpected request")
			}
			w.Write([]byte(tc.body))
		}))
		var out bytes.Buffer
		got := readLocalPermissions(s.Client(), s.URL, token, &out)
		s.Close()
		if got != tc.code || (got == 1 && out.Len() != 0) {
			t.Fatal(got, tc.code, out.String())
		}
	}
}
