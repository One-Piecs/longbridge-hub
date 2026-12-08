package researchview

import (
	"crypto/sha256"
	"encoding/hex"
	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
	"testing"
	"time"
)

func TestRawIdentityAndRebuild(t *testing.T) {
	d := storage.Dataset{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Source: "longbridge", Scope: "fixture", Basis: "date-v1"}
	k, _ := d.Key()
	h := sha256.Sum256([]byte(k))
	p := storage.SnapshotCursor{EventCursor: storage.EventCursor{DatabaseID: "0123456789abcdef0123456789abcdef", DatasetHash: hex.EncodeToString(h[:]), EventID: 7}, CommitID: 5}
	w := storage.Interval{Start: 60000, End: 120000}
	now := time.UnixMilli(180000)
	end := int64(120000)
	rows := []storage.Observation{{Bar: hub.Bar{OpenAt: 60000, CloseAt: &end, Open: "10", High: "12", Low: "9", Close: "11", Volume: 1}, ReceivedAt: 120001, Revision: 1, CommitID: 5}}
	a, e := Raw(d, w, p, rows, now)
	if e != nil {
		t.Fatal(e)
	}
	plan, e := RebuildPlan(Input{}, a)
	if e != nil || plan.Action != "rebuild" {
		t.Fatal(plan, e)
	}
	_, _, r := a.Export()
	*r[0].Origin.Bar.CloseAt = 0
	*rows[0].Bar.CloseAt = 0
	_, _, r = a.Export()
	if *r[0].Bar.CloseAt != 120000 || *r[0].Origin.Bar.CloseAt != 120000 {
		t.Fatal(r)
	}
	*rows[0].Bar.CloseAt = 120000
	b, e := Raw(d, w, p, rows, now.Add(time.Second))
	if e != nil || a.ID() != b.ID() {
		t.Fatal(b, e)
	}
	plan, e = RebuildPlan(a, b)
	if e != nil || plan.Action != "unchanged" {
		t.Fatal(plan, e)
	}
	p.EventID++
	p.CommitID++
	b, e = Raw(d, w, p, rows, now)
	if e != nil {
		t.Fatal(e)
	}
	plan, e = RebuildPlan(a, b)
	if e != nil || plan.Action != "metadata_only" {
		t.Fatal(plan, e)
	}
	p.EventID++
	p.CommitID++
	rows[0].Bar.Close = "12"
	rows[0].Revision++
	rows[0].CommitID = p.CommitID
	c, e := Raw(d, w, p, rows, now)
	if e != nil {
		t.Fatal(e)
	}
	plan, e = RebuildPlan(b, c)
	if e != nil || plan.Action != "rebuild" || plan.From != w.Start {
		t.Fatal(plan, e)
	}
	if _, e = RebuildPlan(c, a); e == nil {
		t.Fatal("rollback")
	}
	p.DatabaseID = "1123456789abcdef0123456789abcdef"
	c, e = Raw(d, w, p, rows, now)
	if e != nil {
		t.Fatal(e)
	}
	plan, e = RebuildPlan(b, c)
	if e != nil || plan.Reason != "database_changed" {
		t.Fatal(plan, e)
	}
	if _, e = Raw(d, w, p, rows, time.UnixMilli(120000)); e == nil {
		t.Fatal("future receipt")
	}
	d.Scope = "other"
	if _, e = Raw(d, w, p, rows, now); e == nil {
		t.Fatal("cross scope pin")
	}
}

func TestForwardFactorInvalidation(t *testing.T) {
	d := storage.Dataset{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Source: "longbridge", Scope: "fixture", Basis: "date-v1"}
	k, _ := d.Key()
	h := sha256.Sum256([]byte(k))
	p := storage.SnapshotCursor{EventCursor: storage.EventCursor{DatabaseID: "0123456789abcdef0123456789abcdef", DatasetHash: hex.EncodeToString(h[:]), EventID: 7}, CommitID: 5}
	w := storage.Interval{Start: 60000, End: 180000}
	now := time.UnixMilli(250000)
	end := int64(120000)
	rows := []storage.Observation{{Bar: hub.Bar{OpenAt: 60000, CloseAt: &end, Open: "10", High: "12", Low: "9", Close: "11", Volume: 1}, ReceivedAt: 120001, Revision: 1, CommitID: 5}}
	f := adjustment.FactorSet{Raw: d, Interval: w, KnownAt: 200000, Source: "fixture", Evidence: "synthetic", Bands: []adjustment.Band{{Interval: storage.Interval{Start: 60000, End: 120000}, Factor: "0.5"}, {Interval: storage.Interval{Start: 120000, End: 180000}, Factor: "1"}}}
	build := func(f adjustment.FactorSet) (Input, error) {
		v, e := adjustment.ProjectForward(f, d, w, rows, now)
		if e != nil {
			return Input{}, e
		}
		return Forward(adjustment.Record{ID: 1, Basis: v.Dataset.Basis, RegisteredAt: 220000, Factors: f}, d, w, p, rows, now)
	}
	a, e := build(f)
	if e != nil {
		t.Fatal(e)
	}
	_, _, r := a.Export()
	if r[0].Bar.Close != "5.5" || r[0].KnownAt != 220000 || r[0].Origin.Bar.Close != "11" {
		t.Fatal(r)
	}
	f.Bands[0].Factor = "0.4"
	b, e := build(f)
	if e != nil {
		t.Fatal(e)
	}
	plan, e := RebuildPlan(a, b)
	if e != nil || plan.Reason != "identity_changed" || plan.Action != "rebuild" {
		t.Fatal(plan, e)
	}
}
