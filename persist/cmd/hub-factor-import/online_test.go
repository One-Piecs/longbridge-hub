package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestOnlineImportExplicitLoopbackAndReceipt(t *testing.T) {
	const token = "synthetic-admin-token-with-32-bytes"
	t.Setenv("LB_HUB_FACTOR_ADMIN_TOKEN", token)
	i := storage.Interval{Start: 60000, End: 180000}
	f := adjustment.FactorSet{Raw: storage.Dataset{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Source: "longbridge", Scope: "fixture", Basis: "date-v1"}, Interval: i, KnownAt: 200000, Source: "fixture", Evidence: "synthetic", Bands: []adjustment.Band{{Interval: i, Factor: "1"}}}
	raw, _ := json.Marshal(f)
	hash := func(b []byte) string { v := sha256.Sum256(b); return hex.EncodeToString(v[:]) }
	view, e := adjustment.ProjectForward(f, f.Raw, i, nil, time.Now())
	if e != nil {
		t.Fatal(e)
	}
	rec := adjustment.Record{ID: 1, Basis: view.Dataset.Basis, RegisteredAt: 200001, Factors: view.Factors}
	receipt, _ := json.Marshal(rec)
	var calls, mode atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		body, _ := io.ReadAll(r.Body)
		if r.Method != "POST" || r.URL.Path != "/v3/admin/factors/import" || r.Header.Get("Authorization") != "Bearer "+token || r.Header.Get("X-Factor-Import-Permit") != "1" || r.Header.Get("X-Factor-Input-SHA256") != hash(raw) || !bytes.Equal(body, raw) {
			t.Error("invalid import request")
		}
		switch mode.Load() {
		case 1:
			w.Header().Set("Location", "http://127.0.0.1:1/")
			w.WriteHeader(307)
		case 2:
			w.Header().Set("X-Factor-SHA256", hash(raw))
			_, _ = w.Write(receipt)
		default:
			w.Header().Set("X-Factor-SHA256", hash(receipt))
			_, _ = w.Write(receipt)
		}
	}))
	defer srv.Close()
	path := filepath.Join(t.TempDir(), "input.json")
	if e = os.WriteFile(path, raw, 0600); e != nil {
		t.Fatal(e)
	}
	args := []string{"-hub", srv.URL, "-file", path, "-sha256", hash(raw), "-scope", "fixture", "-factor-source", "fixture"}
	var out, stderr bytes.Buffer
	if e = run(args, &out, &stderr); e == nil || calls.Load() != 0 {
		t.Fatal(e)
	}
	args = append(args, "-permit-import")
	if e = run(append(append([]string{}, args...), "-data", t.TempDir()), &out, &stderr); e == nil || calls.Load() != 0 {
		t.Fatal(e)
	}
	if e = run(args, &out, &stderr); e != nil || calls.Load() != 1 || !bytes.Equal(out.Bytes(), receipt) {
		t.Fatal(e, out.String())
	}
	for _, m := range []int32{1, 2} {
		mode.Store(m)
		out.Reset()
		if e = run(args, &out, &stderr); e == nil || out.Len() != 0 {
			t.Fatal(m, e)
		}
	}
	if calls.Load() != 3 {
		t.Fatal("unexpected retry", calls.Load())
	}
	if _, e = submitFactor("http://example.com:44131", token, raw, hash(raw), view); e == nil {
		t.Fatal("non-loopback accepted")
	}
}
