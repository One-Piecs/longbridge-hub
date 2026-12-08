package researchview

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func snapshotFixture() SnapshotSpec {
	d := storage.Dataset{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Source: "longbridge", Scope: "fixture", Basis: "date-v1"}
	k, _ := d.Key()
	h := sha256.Sum256([]byte(k))
	p := storage.SnapshotCursor{EventCursor: storage.EventCursor{DatabaseID: "0123456789abcdef0123456789abcdef", DatasetHash: hex.EncodeToString(h[:]), EventID: 9007199254740993}, CommitID: 9007199254740993}
	end := int64(120000)
	return SnapshotSpec{AsOf: 250000, Raw: d, Interval: storage.Interval{Start: 60000, End: 180000}, Pin: &p, Rows: []storage.Observation{{Bar: hub.Bar{OpenAt: 60000, CloseAt: &end, Open: "10.000000000000001", High: "12", Low: "9", Close: "11", Volume: 1}, ReceivedAt: 120001, Revision: 1, CommitID: p.CommitID}}}
}
func TestSnapshotReplayAndIntegrity(t *testing.T) {
	spec := snapshotFixture()
	s, e := Seal(spec)
	if e != nil {
		t.Fatal(e)
	}
	original, e := s.Replay(time.UnixMilli(spec.AsOf))
	if e != nil {
		t.Fatal(e)
	}
	*spec.Rows[0].Bar.CloseAt = 1
	raw := s.Bytes()
	raw[0] = 0
	restored, e := DecodeSnapshot(s.Bytes())
	if e != nil || restored.ID() != s.ID() {
		t.Fatal(e)
	}
	if _, e = restored.Replay(time.UnixMilli(spec.AsOf - 1)); e == nil {
		t.Fatal("future snapshot")
	}
	i, e := restored.Replay(time.UnixMilli(spec.AsOf + 1))
	if e != nil || i.ID() != original.ID() {
		t.Fatal(e)
	}
	_, _, rows := i.Export()
	if *rows[0].Bar.CloseAt != 120000 || rows[0].Origin.CommitID != 9007199254740993 {
		t.Fatal(rows)
	}
	var env snapshotEnvelope
	if e = json.Unmarshal(s.Bytes(), &env); e != nil {
		t.Fatal(e)
	}
	env.Spec.Rows[0].Bar.Close = "12"
	raw, _ = json.Marshal(env)
	if _, e = DecodeSnapshot(raw); e == nil {
		t.Fatal("changed input")
	}
	if _, e = DecodeSnapshot(append(s.Bytes(), ' ')); e == nil {
		t.Fatal("noncanonical")
	}
}
func TestSnapshotFactorEvidence(t *testing.T) {
	spec := snapshotFixture()
	f := adjustment.FactorSet{Raw: spec.Raw, Interval: spec.Interval, KnownAt: 200000, Source: "fixture", Evidence: "synthetic", Bands: []adjustment.Band{{Interval: storage.Interval{Start: 60000, End: 120000}, Factor: "0.5"}, {Interval: storage.Interval{Start: 120000, End: 180000}, Factor: "1"}}}
	v, e := adjustment.ProjectForward(f, spec.Raw, spec.Interval, spec.Rows, time.UnixMilli(spec.AsOf))
	if e != nil {
		t.Fatal(e)
	}
	spec.Factor = &adjustment.Record{ID: 1, Basis: v.Dataset.Basis, RegisteredAt: 220000, Factors: f}
	s, e := Seal(spec)
	if e != nil {
		t.Fatal(e)
	}
	r, e := DecodeSnapshot(s.Bytes())
	if e != nil {
		t.Fatal(e)
	}
	i, e := r.Replay(time.UnixMilli(spec.AsOf))
	if e != nil {
		t.Fatal(e)
	}
	d, _, rows := i.Export()
	if d.Basis != v.Dataset.Basis || rows[0].Bar.Close != "5.5" || rows[0].KnownAt != 220000 {
		t.Fatal(d, rows)
	}
	spec.AsOf = 219999
	if _, e = Seal(spec); e == nil {
		t.Fatal("future factor")
	}
}
