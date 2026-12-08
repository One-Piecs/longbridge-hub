// Package researchview defines immutable analytical inputs, not analysis signals.
package researchview

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

type Row struct {
	Bar     hub.Bar             `json:"bar"`
	Origin  storage.Observation `json:"origin"`
	KnownAt int64               `json:"known_at"`
}

// Input is constructed only from validated inputs. Export returns an isolated
// copy. An input is not evidence of bar coverage, authority or analysis readiness.
type Input struct {
	id   string
	data payload
}
type payload struct {
	Mode     string                  `json:"mode"`
	Dataset  storage.Dataset         `json:"dataset"`
	Interval storage.Interval        `json:"interval"`
	Pin      *storage.SnapshotCursor `json:"raw_pin,omitempty"`
	Rows     []Row                   `json:"rows"`
}

func digest(v any) string {
	b, _ := json.Marshal(v)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}
func makeInput(p payload) Input { return Input{digest(p), p} }
func (i Input) ID() string      { return i.id }

// Export returns an isolated typed Go copy, including exact decimal values.
// Int64 fields are local Go JSON, not a JavaScript wire format.
func (i Input) Export() (dataset storage.Dataset, interval storage.Interval, rows []Row) {
	b, _ := json.Marshal(i.data.Rows)
	_ = json.Unmarshal(b, &rows)
	return i.data.Dataset, i.data.Interval, rows
}
func validPin(d storage.Dataset, p storage.SnapshotCursor) bool {
	k, e := d.Key()
	if e != nil {
		return false
	}
	b, e := hex.DecodeString(p.DatabaseID)
	h := sha256.Sum256([]byte(k))
	return e == nil && len(b) == 16 && hex.EncodeToString(b) == p.DatabaseID && p.DatasetHash == hex.EncodeToString(h[:]) && p.EventID >= 0 && p.CommitID >= 0 && (p.EventID == 0) == (p.CommitID == 0)
}
func rawRows(d storage.Dataset, w storage.Interval, p storage.SnapshotCursor, rows []storage.Observation, asOf time.Time) (storage.Dataset, []Row, error) {
	if !validPin(d, p) || d.Source != "longbridge" || d.Basis != "date-v1" || d.Adjustment != "none" || d.Session != "regular" || (d.Period != "1m" && d.Period != "1d") || w.Start < 0 || w.End <= w.Start || w.End > asOf.UnixMilli() {
		return d, nil, hub.ErrInvalid
	}
	if len(rows) > 10000 {
		return d, nil, hub.ErrCapacity
	}
	d.Symbol, _ = hub.Normalize(d.Symbol)
	out := make([]Row, 0, len(rows))
	var prev int64
	for _, o := range rows {
		at := o.Bar.OpenAt
		if o.Validate() != nil || at <= prev || at < w.Start || at >= w.End || o.ReceivedAt < at || o.ReceivedAt > asOf.UnixMilli() || o.Revision <= 0 || o.CommitID <= 0 || o.CommitID > p.CommitID {
			return d, nil, hub.ErrInvalid
		}
		out = append(out, Row{o.Bar, o, o.ReceivedAt})
		prev = at
	}
	// Detach the caller's pointer-bearing observations.
	b, e := json.Marshal(out)
	if e != nil {
		return d, nil, e
	}
	var detached []Row
	if e = json.Unmarshal(b, &detached); e != nil {
		return d, nil, e
	}
	return d, detached, nil
}

// Raw requires a caller-assembled, complete set of snapshot pages for one pin.
// This validates the supplied rows; it cannot prove pages were not omitted.
func Raw(d storage.Dataset, w storage.Interval, p storage.SnapshotCursor, rows []storage.Observation, asOf time.Time) (Input, error) {
	d, r, e := rawRows(d, w, p, rows, asOf)
	if e != nil {
		return Input{}, e
	}
	return makeInput(payload{"raw", d, w, &p, r}), nil
}

// Forward uses the same pinned raw rows and a locally registered factor record.
func Forward(rec adjustment.Record, d storage.Dataset, w storage.Interval, p storage.SnapshotCursor, rows []storage.Observation, asOf time.Time) (Input, error) {
	d, _, e := rawRows(d, w, p, rows, asOf)
	if e != nil {
		return Input{}, e
	}
	v, e := rec.Project(d, w, rows, asOf)
	if e != nil {
		return Input{}, e
	}
	out := make([]Row, 0, len(v.Bars))
	for _, b := range v.Bars {
		out = append(out, Row{b.Bar, b.Raw, b.KnownAt})
	}
	return makeInput(payload{"factor_forward", v.Dataset, w, &p, out}), nil
}

// ProviderForward accepts exactly one validated provider capture; no raw pin or
// factor is invented. All bars are available no earlier than capture completion.
func ProviderForward(v historysync.ForwardSnapshot, asOf time.Time) (Input, error) {
	if e := v.Validate(asOf); e != nil {
		return Input{}, e
	}
	rows := make([]Row, 0, len(v.Bars))
	for _, o := range v.Bars {
		rows = append(rows, Row{o.Bar, o, v.CapturedAt})
	}
	return makeInput(payload{"provider_forward", v.Dataset, v.Interval, nil, rows}), nil
}

type Plan struct {
	Action  string `json:"action"`
	Reason  string `json:"reason"`
	From    int64  `json:"from"`
	InputID string `json:"input_id"`
}

// RebuildPlan conservatively invalidates the entire requested analysis range
// on any changed data or identity. No Chan/Wave/Pine partial recompute is claimed.
func RebuildPlan(old, next Input) (Plan, error) {
	if next.id == "" {
		return Plan{}, hub.ErrInvalid
	}
	p := Plan{Action: "rebuild", From: next.data.Interval.Start, InputID: next.id}
	if old.id == "" {
		p.Reason = "initial"
		return p, nil
	}
	if old.id == next.id {
		return Plan{Action: "unchanged", Reason: "same_input", InputID: next.id}, nil
	}
	a, b := old.data, next.data
	if a.Dataset != b.Dataset || a.Mode != b.Mode || a.Interval != b.Interval || (a.Pin == nil) != (b.Pin == nil) {
		p.Reason = "identity_changed"
		return p, nil
	}
	if a.Pin != nil && a.Pin.DatabaseID != b.Pin.DatabaseID {
		p.Reason = "database_changed"
		return p, nil
	}
	if a.Pin != nil && (b.Pin.EventID < a.Pin.EventID || b.Pin.CommitID < a.Pin.CommitID) {
		return Plan{}, hub.ErrInvalid
	}
	if a.Pin != nil && *a.Pin == *b.Pin {
		return Plan{}, hub.ErrInvalid
	}
	if digest(a.Rows) == digest(b.Rows) {
		return Plan{Action: "metadata_only", Reason: "pin_advanced", InputID: next.id}, nil
	}
	p.Reason = "observations_changed"
	return p, nil
}
