package longbridge

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestDesktopRegistrationContract(t *testing.T) {
	var calls atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		var body struct {
			Name string   `json:"client_name"`
			URIs []string `json:"redirect_uris"`
			Auth string   `json:"token_endpoint_auth_method"`
		}
		if r.Method != "POST" || json.NewDecoder(r.Body).Decode(&body) != nil || body.Name != "OpenBar" || len(body.URIs) != 1 || body.URIs[0] != "http://localhost:60355/callback" || body.Auth != "none" {
			t.Error("invalid registration")
		}
		if n == 1 {
			io.WriteString(w, `{"client_id":"fixture"}`)
		} else {
			io.WriteString(w, `{"client_id":"../bad"}`)
		}
	}))
	defer s.Close()
	if id, err := registerDesktopClient(context.Background(), s.Client(), s.URL); err != nil || id != "fixture" {
		t.Fatal(id, err)
	}
	if _, err := registerDesktopClient(context.Background(), s.Client(), s.URL); err == nil || calls.Load() != 2 {
		t.Fatal(err, calls.Load())
	}
}
