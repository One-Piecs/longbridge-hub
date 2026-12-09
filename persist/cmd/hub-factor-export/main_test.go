package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"github.com/One-Piecs/longbridge-hub/v3/owner"
	"github.com/One-Piecs/longbridge-hub/v3/persist"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestExportRegisteredFactor(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "factors.db")
	r, err := persist.OpenFactorRegistry(ctx, path, 2)
	if err != nil {
		t.Fatal(err)
	}
	d := storage.Dataset{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Source: "longbridge", Scope: "fixture", Basis: "date-v1"}
	i := storage.Interval{Start: 60000, End: 180000}
	f := adjustment.FactorSet{Raw: d, Interval: i, KnownAt: 200000, Source: "fixture", Evidence: "synthetic", Bands: []adjustment.Band{{Interval: i, Factor: "1"}}}
	a, err := r.Register(ctx, f)
	if err != nil {
		t.Fatal(err)
	}
	f.KnownAt++
	b, err := r.Register(ctx, f)
	if err != nil {
		t.Fatal(err)
	}
	if err = r.Close(); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	args := []string{"-data", dir, "-symbol", "AAPL.US", "-scope", "fixture", "-factor-source", "fixture"}
	var out, stderr bytes.Buffer
	if err = run(args, &out, &stderr); err == nil || out.Len() != 0 {
		t.Fatal(err)
	}
	args = append(args, "-permit-export")
	lock, err := owner.Acquire(dir)
	if err != nil {
		t.Fatal(err)
	}
	err = run(args, &out, &stderr)
	lock.Release()
	if !errors.Is(err, owner.ErrHeld) || out.Len() != 0 {
		t.Fatal(err)
	}
	if err = run(args, &out, &stderr); err != nil {
		t.Fatal(err)
	}
	var got adjustment.Record
	if err = json.Unmarshal(out.Bytes(), &got); err != nil || got.ID != b.ID || got.Basis != b.Basis {
		t.Fatal(got, err)
	}
	h := sha256.Sum256(out.Bytes())
	if !strings.Contains(stderr.String(), "factor_sha256="+hex.EncodeToString(h[:])) {
		t.Fatal(stderr.String())
	}
	out.Reset()
	if err = run(append(args, "-basis", a.Basis), &out, &stderr); err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(out.Bytes(), &got); err != nil || got.ID != a.ID {
		t.Fatal(got, err)
	}
	out.Reset()
	if err = run(append(args, "-scope", "other"), &out, &stderr); !errors.Is(err, adjustment.ErrFactorUnavailable) || out.Len() != 0 {
		t.Fatal(err)
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("registry file changed", err)
	}
}
func TestExportMissingRegistry(t *testing.T) {
	dir := t.TempDir()
	var out, stderr bytes.Buffer
	err := run([]string{"-data", dir, "-symbol", "AAPL.US", "-scope", "fixture", "-factor-source", "fixture", "-permit-export"}, &out, &stderr)
	if err == nil || out.Len() != 0 {
		t.Fatal(err)
	}
	if _, err = os.Stat(filepath.Join(dir, "factors.db")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
}
