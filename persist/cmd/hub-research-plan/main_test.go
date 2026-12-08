package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/One-Piecs/longbridge-hub/v3/persist"
	"github.com/One-Piecs/longbridge-hub/v3/researchview"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestPlanCommand(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	a, err := persist.OpenResearchArchive(ctx, filepath.Join(dir, "research.db"), 2)
	if err != nil {
		t.Fatal(err)
	}
	d := storage.Dataset{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Source: "longbridge", Scope: "fixture", Basis: "date-v1"}
	key, _ := d.Key()
	h := sha256.Sum256([]byte(key))
	p := storage.SnapshotCursor{EventCursor: storage.EventCursor{DatabaseID: "0123456789abcdef0123456789abcdef", DatasetHash: hex.EncodeToString(h[:])}}
	s, err := researchview.Seal(researchview.SnapshotSpec{AsOf: 250000, Raw: d, Interval: storage.Interval{Start: 60000, End: 180000}, Pin: &p})
	if err != nil {
		a.Close()
		t.Fatal(err)
	}
	saved, err := a.Save(ctx, s)
	if err != nil {
		a.Close()
		t.Fatal(err)
	}
	if err = a.Close(); err != nil {
		t.Fatal(err)
	}
	args := []string{"-data", dir, "-ids", s.ID(), "-as-of-ms", strconv.FormatInt(saved.SavedAt, 10), "-permit-export"}
	var b, again bytes.Buffer
	if err = run(args, &b); err != nil {
		t.Fatal(err)
	}
	var v researchview.Timeline
	if err = json.Unmarshal(b.Bytes(), &v); err != nil || len(v.Steps) != 1 || v.Steps[0].Plan.Reason != "initial" || v.Steps[0].SavedAt != saved.SavedAt {
		t.Fatal(v, err)
	}
	if err = run(args, &again); err != nil || !bytes.Equal(b.Bytes(), again.Bytes()) {
		t.Fatal("report changed", err)
	}
	b.Reset()
	args[5] = strconv.FormatInt(saved.SavedAt-1, 10)
	if err = run(args, &b); err == nil || b.Len() != 0 {
		t.Fatal("early output", err)
	}
	args[5] = strconv.FormatInt(saved.SavedAt, 10)
	if err = run(args[:6], &b); err == nil || b.Len() != 0 {
		t.Fatal("permission bypass", err)
	}
}
