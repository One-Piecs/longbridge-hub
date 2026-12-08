package researchview

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func displayFixture(t *testing.T) ArchivedSnapshot {
	t.Helper()
	spec := snapshotFixture()
	f := adjustment.FactorSet{Raw: spec.Raw, Interval: spec.Interval, KnownAt: 200000, Source: "fixture", Evidence: "synthetic", Bands: []adjustment.Band{{Interval: storage.Interval{Start: 60000, End: 120000}, Factor: "0.5"}, {Interval: storage.Interval{Start: 120000, End: 180000}, Factor: "1"}}}
	v, err := adjustment.ProjectForward(f, spec.Raw, spec.Interval, spec.Rows, time.UnixMilli(spec.AsOf))
	if err != nil {
		t.Fatal(err)
	}
	spec.Factor = &adjustment.Record{ID: 1, Basis: v.Dataset.Basis, RegisteredAt: 220000, Factors: f}
	s, err := Seal(spec)
	if err != nil {
		t.Fatal(err)
	}
	return ArchivedSnapshot{s, 300000}
}

func TestEncodeDisplay(t *testing.T) {
	r := displayFixture(t)
	if _, err := r.EncodeDisplay(time.UnixMilli(299999)); !errors.Is(err, ErrSnapshotUnavailable) {
		t.Fatal(err)
	}
	raw, err := r.EncodeDisplay(time.UnixMilli(300000))
	if err != nil {
		t.Fatal(err)
	}
	gold, err := os.ReadFile("testdata/display-v1.json")
	if err != nil || !bytes.Equal(raw, gold) {
		t.Fatal("portable fixture drift", err)
	}
	var v DisplayBundle
	if err = json.Unmarshal(raw, &v); err != nil || v.SnapshotID != r.Snapshot.ID() || v.SavedAt != 300000 || v.Coverage != "unknown" || v.VolumeUnit != "provider_raw" || len(v.Rows) != 1 || v.Rows[0].Bar.Close != "5.5" || v.Rows[0].Origin.CommitID != 9007199254740993 || v.Rows[0].Bar.Confirmed != nil {
		t.Fatal(v, err)
	}
	plain, err := Seal(snapshotFixture())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = (ArchivedSnapshot{plain, 300000}).EncodeDisplay(time.UnixMilli(300000)); !errors.Is(err, hub.ErrUnsupported) {
		t.Fatal("raw display must be explicit, not forward fallback", err)
	}
}
