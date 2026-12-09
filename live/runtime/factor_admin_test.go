package runtime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/owner"
	"github.com/One-Piecs/longbridge-hub/v3/persist"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestOnlineFactorImportOwnerIsolation(t *testing.T) {
	const reader = "synthetic-reader-token"
	const admin = "synthetic-admin-token-with-32-bytes"
	env := persistenceEnv()
	env["LB_HUB_FACTOR_IMPORT_ALLOWED"] = "1"
	env["LB_HUB_FACTOR_SOURCE"] = "fixture"
	get := func(k string) string { return env[k] }
	for _, v := range []string{"", reader, "short", strings.Repeat(" ", 32)} {
		env["LB_HUB_FACTOR_ADMIN_TOKEN"] = v
		if _, e := readPersistenceConfig(get, reader); e == nil {
			t.Fatal("invalid admin configuration admitted")
		}
	}
	env["LB_HUB_FACTOR_ADMIN_TOKEN"] = admin
	c, e := readPersistenceConfig(get, reader)
	if e != nil {
		t.Fatal(e)
	}
	dir := t.TempDir()
	lock, e := owner.Acquire(dir)
	if e != nil {
		t.Fatal(e)
	}
	defer lock.Release()
	ctx := context.Background()
	reg, e := persist.OpenFactorRegistry(ctx, filepath.Join(dir, "factors.db"), 1024)
	if e != nil {
		t.Fatal(e)
	}
	d := storage.Dataset{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Source: "longbridge", Scope: c.api.Scope, Basis: "date-v1"}
	i := storage.Interval{Start: 60000, End: 180000}
	f := adjustment.FactorSet{Raw: d, Interval: i, KnownAt: i.End + 1, Source: "fixture", Evidence: "synthetic", Bands: []adjustment.Band{{Interval: i, Factor: "1"}}}
	old, e := reg.Register(ctx, f)
	if e != nil {
		t.Fatal(e)
	}
	if e = reg.Close(); e != nil {
		t.Fatal(e)
	}
	h, e := openPersistentHistory(ctx, dir, c, bootstrapSource(func(context.Context, storage.Dataset, storage.Interval, int) (historysync.Page, error) {
		t.Fatal("provider request")
		return historysync.Page{}, nil
	}))
	if e != nil {
		t.Fatal(e)
	}
	defer h.Close()
	handler := combineHandlers(http.NotFoundHandler(), h)
	if other, e := owner.Acquire(dir); e == nil {
		other.Release()
		t.Fatal("owner lock bypass")
	}
	f.KnownAt++
	f.Evidence = "synthetic successor"
	raw, _ := json.Marshal(f)
	hash := func(b []byte) string { v := sha256.Sum256(b); return hex.EncodeToString(v[:]) }
	call := func(method, path, token, permit, pin string, body []byte) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, bytes.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set("Content-Type", "application/json")
		if permit != "" {
			r.Header.Set("X-Factor-Import-Permit", permit)
		}
		if pin != "" {
			r.Header.Set("X-Factor-Input-SHA256", pin)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		return w
	}
	const path = "/v3/admin/factors/import"
	const readPath = "/v3/factors?symbol=AAPL.US"
	for _, tc := range []struct {
		token, permit, pin string
		status             int
	}{
		{reader, "1", hash(raw), 401}, {admin, "", hash(raw), 400}, {admin, "1", strings.Repeat("0", 64), 400},
	} {
		if w := call("POST", path, tc.token, tc.permit, tc.pin, raw); w.Code != tc.status {
			t.Fatal(w.Code, w.Body)
		}
	}
	dup := append([]byte(`{"known_at":1,`), raw[1:]...)
	if w := call("POST", path, admin, "1", hash(dup), dup); w.Code != 400 {
		t.Fatal(w.Code)
	}
	wrong := f
	wrong.Raw.Scope = "other"
	body, _ := json.Marshal(wrong)
	if w := call("POST", path, admin, "1", hash(body), body); w.Code != 409 {
		t.Fatal(w.Code)
	}
	if w := call("GET", readPath, admin, "", "", nil); w.Code != 401 {
		t.Fatal(w.Code)
	}
	read := func() adjustment.Record {
		w := call("GET", readPath, reader, "", "", nil)
		var r adjustment.Record
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &r) != nil {
			t.Fatal(w.Code, w.Body)
		}
		return r
	}
	if read().ID != old.ID {
		t.Fatal("invalid imports mutated registry")
	}
	w := call("POST", path, admin, "1", hash(raw), raw)
	var rec adjustment.Record
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &rec) != nil || rec.ID <= old.ID || w.Header().Get("X-Factor-SHA256") != hash(w.Body.Bytes()) {
		t.Fatal(w.Code, w.Body)
	}
	if got := read(); got.ID != rec.ID || got.Basis != rec.Basis {
		t.Fatal(got)
	}
	again := call("POST", path, admin, "1", hash(raw), raw)
	if again.Code != 200 || !bytes.Equal(again.Body.Bytes(), w.Body.Bytes()) {
		t.Fatal("not idempotent", again.Code)
	}
	f.Evidence = "conflicting same knowledge time"
	body, _ = json.Marshal(f)
	if w := call("POST", path, admin, "1", hash(body), body); w.Code != 409 {
		t.Fatal(w.Code)
	}
	if read().ID != rec.ID {
		t.Fatal("conflict mutated registry")
	}
	// Existing read-only configuration is unchanged and cannot import.
	if e = h.Close(); e != nil {
		t.Fatal(e)
	}
	c.factorAdminToken = ""
	h2, e := openPersistentHistory(ctx, dir, c, bootstrapSource(func(context.Context, storage.Dataset, storage.Interval, int) (historysync.Page, error) {
		t.Fatal("provider request")
		return historysync.Page{}, nil
	}))
	if e != nil {
		t.Fatal(e)
	}
	defer h2.Close()
	handler = combineHandlers(http.NotFoundHandler(), h2)
	if w := call("POST", path, reader, "1", hash(raw), raw); w.Code == 200 {
		t.Fatal("disabled import admitted")
	}
	if read().ID != rec.ID {
		t.Fatal("committed record not durable")
	}
}
