package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
)

// TestOpenBarCapabilitiesWireContract exports synthetic responses from the
// actual live wrapper, without constructing an OAuth or provider context.
func TestOpenBarCapabilitiesWireContract(t *testing.T) {
	out := os.Getenv("HUB_SYNTHETIC_CAPABILITIES_OUT")
	if out == "" { t.Skip("explicit transcript output not requested") }
	responses := make(map[string]json.RawMessage)
	for _, tc := range []struct{name string; persistent bool}{{"live",false},{"persistent",true}} {
		h := withCapabilities(http.NotFoundHandler(),"synthetic-token-123",tc.persistent, false)
		r := httptest.NewRequest("GET","/v3/deployment-capabilities",nil)
		r.Header.Set("Authorization","Bearer synthetic-token-123")
		w := httptest.NewRecorder()
		h.ServeHTTP(w,r)
		if w.Code != 200 || !json.Valid(w.Body.Bytes()) {t.Fatal(w.Code)}
		responses[tc.name] = append(json.RawMessage(nil),w.Body.Bytes()...)
	}
	data,err := json.Marshal(responses)
	if err != nil {t.Fatal(err)}
	if err=os.WriteFile(out,data,0600);err!=nil {t.Fatal(err)}
}
