package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestImportPinnedFactor(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "input.json")
	i := storage.Interval{Start: 60000, End: 180000}
	f := adjustment.FactorSet{Raw: storage.Dataset{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Source: "longbridge", Scope: "fixture", Basis: "date-v1"}, Interval: i, KnownAt: 200000, Source: "fixture", Evidence: "synthetic", Bands: []adjustment.Band{{Interval: i, Factor: "1"}}}
	raw, _ := json.Marshal(f)
	h := sha256.Sum256(raw)
	if e := os.WriteFile(path, raw, 0600); e != nil {
		t.Fatal(e)
	}
	args := []string{"-data", dir, "-file", path, "-sha256", hex.EncodeToString(h[:]), "-scope", "fixture", "-factor-source", "fixture"}
	var out, stderr bytes.Buffer
	if e := run(args, &out, &stderr); e == nil {
		t.Fatal("missing permission")
	}
	if _, e := os.Stat(filepath.Join(dir, "factors.db")); !os.IsNotExist(e) {
		t.Fatal(e)
	}
	args = append(args, "-permit-import")
	if e := run(append(append([]string{}, args...), "-scope", "other"), &out, &stderr); e == nil {
		t.Fatal("scope mismatch")
	}
	if e := run(args, &out, &stderr); e != nil {
		t.Fatal(e)
	}
	var a, b adjustment.Record
	if e := json.Unmarshal(out.Bytes(), &a); e != nil || a.ID != 1 {
		t.Fatal(a, e)
	}
	out.Reset()
	if e := run(args, &out, &stderr); e != nil {
		t.Fatal(e)
	}
	if e := json.Unmarshal(out.Bytes(), &b); e != nil || a.ID != b.ID || a.RegisteredAt != b.RegisteredAt || a.Basis != b.Basis {
		t.Fatal(b, e)
	}
}
