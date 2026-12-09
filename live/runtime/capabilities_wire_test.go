package runtime

import (
	"context"
	"encoding/json"
	"path/filepath"

	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/owner"
	"github.com/One-Piecs/longbridge-hub/v3/persist"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
)

// TestOpenBarCapabilitiesWireContract exports synthetic responses from the
// actual live wrapper, without constructing an OAuth or provider context.
func TestOpenBarCapabilitiesWireContract(t *testing.T) {
	out := os.Getenv("HUB_SYNTHETIC_CAPABILITIES_OUT")
	if out == "" {
		t.Skip("explicit transcript output not requested")
	}
	responses := make(map[string]json.RawMessage)
	for _, tc := range []struct {
		name       string
		persistent bool
	}{{"live", false}, {"persistent", true}} {
		h := withCapabilities(http.NotFoundHandler(), "synthetic-token-123", tc.persistent, false)
		r := httptest.NewRequest("GET", "/v3/deployment-capabilities", nil)
		r.Header.Set("Authorization", "Bearer synthetic-token-123")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != 200 || !json.Valid(w.Body.Bytes()) {
			t.Fatal(w.Code)
		}
		responses[tc.name] = append(json.RawMessage(nil), w.Body.Bytes()...)
	}
	// Mount an actual existing SQLite registry through the live startup path.
	const token = "synthetic-token-123"
	dir := t.TempDir()
	lock, err := owner.Acquire(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Release()
	registry, err := persist.OpenFactorRegistry(context.Background(), filepath.Join(dir, "factors.db"), 1024)
	if err != nil {
		t.Fatal(err)
	}
	if err = registry.Close(); err != nil {
		t.Fatal(err)
	}
	env := persistenceEnv()
	env["LB_HUB_FACTOR_SOURCE"] = "synthetic"
	pc, err := readPersistenceConfig(func(k string) string { return env[k] }, token)
	if err != nil {
		t.Fatal(err)
	}
	history, err := openPersistentHistory(context.Background(), dir, pc, bootstrapSource(func(context.Context, storage.Dataset, storage.Interval, int) (historysync.Page, error) {
		t.Fatal("unexpected provider call")
		return historysync.Page{}, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer history.Close()
	h := withCapabilities(combineHandlers(http.NotFoundHandler(), history), token, pc.enabled, history.Factors() != nil)
	for _, tc := range []struct{ name, path string }{{"registered", "/v3/deployment-capabilities"}, {"history", "/v3/capabilities"}} {
		r := httptest.NewRequest("GET", tc.path, nil)
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != 200 || !json.Valid(w.Body.Bytes()) {
			t.Fatal(w.Code)
		}
		responses[tc.name] = append(json.RawMessage(nil), w.Body.Bytes()...)
	}
	data, err := json.Marshal(responses)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(out, data, 0600); err != nil {
		t.Fatal(err)
	}
}
