package realtime

import (
	"context"
	"errors"
	"math"
	"math/big"
	"strings"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

var ErrReferenceTruncated = errors.New("reference minute view is truncated")

// ReferenceReader reads the current cache only. It does not fetch or write.
type ReferenceReader interface {
	View(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error)
}

type MinuteDifference struct {
	OpenAt            int64    `json:"open_at"`
	Status            string   `json:"status"` // match, mismatch, provisional_only, reference_only
	Fields            []string `json:"different_fields,omitempty"`
	LocalRevision     uint64   `json:"local_revision,omitempty"`
	LocalKnownAt      int64    `json:"local_known_at,omitempty"`
	ReferenceRevision int64    `json:"reference_revision,omitempty"`
	ReferenceCommitID int64    `json:"reference_commit_id,omitempty"`
}

type Reconciliation struct {
	Provisional       storage.Dataset    `json:"provisional_dataset"`
	Reference         storage.Dataset    `json:"reference_dataset"`
	Epoch             uint64             `json:"epoch"`
	SnapshotAsOf      int64              `json:"snapshot_as_of"`
	AsOf              int64              `json:"as_of"`
	Interval          storage.Interval   `json:"interval"`
	RepairRequired    bool               `json:"repair_required"`
	ReferenceComplete bool               `json:"reference_coverage_complete"`
	ReferenceMissing  []storage.Interval `json:"reference_unverified_ranges"`
	Differences       []MinuteDifference `json:"differences"`
}

// CompareCachedMinutes compares exact open labels and OHLCV only, using one
// current reference view and one provisional snapshot. It is diagnostic even
// when all values match. It does not assert authority, promote confirmation,
// infer absence from missing labels, or clear the stream's repair flag.
// asOf bounds known receipts/adoption, not a durable point-in-time cursor.
func CompareCachedMinutes(ctx context.Context, reader ReferenceReader, s StreamSnapshot, ref storage.Dataset, want storage.Interval, asOf time.Time) (Reconciliation, error) {
	var out Reconciliation
	if reader == nil {
		return out, hub.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return out, err
	}
	if _, err := s.Dataset.Key(); err != nil {
		return out, err
	}
	if _, err := ref.Key(); err != nil {
		return out, err
	}
	d := s.Dataset
	d.Symbol, _ = hub.Normalize(d.Symbol)
	ref.Symbol, _ = hub.Normalize(ref.Symbol)
	if d.Symbol != ref.Symbol || d.Source != ref.Source || d.Scope != ref.Scope || d.Period != "1m" || ref.Period != "1m" || d.Session != "regular" || ref.Session != "regular" || d.Adjustment != "none" || ref.Adjustment != "none" || !strings.HasPrefix(d.Basis, "trade-minute-v1:") || len(d.Basis) == len("trade-minute-v1:") || ref.Basis != "date-v1" || ref.Source != "longbridge" {
		return out, hub.ErrUnsupported
	}
	ms := asOf.UnixMilli()
	if s.Epoch == 0 || s.AsOf <= 0 || ms < s.AsOf || s.RetainedFrom < 0 || s.RetainedFrom%60000 != 0 || s.RetainedFrom > s.AsOf || want.Start <= 0 || want.Start%60000 != 0 || want.End%60000 != 0 || want.End <= want.Start || want.Start < s.RetainedFrom || want.End > s.AsOf || want.End-want.Start > 120*60000 || len(s.Minutes) > 120 {
		return out, hub.ErrInvalid
	}
	local := make([]MinuteUpdate, 0, len(s.Minutes))
	var previous int64
	for _, u := range s.Minutes {
		o := u.Observation
		at := o.Bar.OpenAt
		if u.Epoch != s.Epoch || u.LocalRevision == 0 || o.Revision != 0 || o.CommitID != 0 || o.Bar.Confirmed != nil || at <= previous || at < s.RetainedFrom || at > s.AsOf || at%60000 != 0 || at > math.MaxInt64-60000 || o.Bar.CloseAt == nil || *o.Bar.CloseAt != at+60000 || o.ReceivedAt < at || u.KnownAt < o.ReceivedAt || u.KnownAt > s.AsOf || o.Validate() != nil {
			return out, hub.ErrInvalid
		}
		previous = at
		if at >= want.Start && at < want.End {
			local = append(local, u)
		}
	}
	v, err := reader.View(ctx, ref, want, 1000)
	if err != nil {
		return out, err
	}
	if err = ctx.Err(); err != nil {
		return out, err
	}
	if v.NextFrom != nil || len(v.Bars) > 1000 {
		return out, ErrReferenceTruncated
	}
	previous = 0
	for _, o := range v.Bars {
		at := o.Bar.OpenAt
		if at <= previous || at < want.Start || at >= want.End || o.ReceivedAt < at || o.ReceivedAt > ms || o.Validate() != nil || o.Revision <= 0 || o.CommitID <= 0 {
			return out, hub.ErrInvalid
		}
		previous = at
	}
	missing, err := storage.MissingRanges(want, v.Coverage)
	if err != nil {
		return out, err
	}
	out = Reconciliation{Provisional: d, Reference: ref, Epoch: s.Epoch, SnapshotAsOf: s.AsOf, AsOf: ms, Interval: want, RepairRequired: s.RepairRequired, ReferenceComplete: len(missing) == 0, ReferenceMissing: missing, Differences: []MinuteDifference{}}
	// Both lists are strictly ordered. Compare only their union of actual labels.
	for i, j := 0, 0; i < len(local) || j < len(v.Bars); {
		var diff MinuteDifference
		switch {
		case j == len(v.Bars) || (i < len(local) && local[i].Observation.Bar.OpenAt < v.Bars[j].Bar.OpenAt):
			u := local[i]
			diff = MinuteDifference{OpenAt: u.Observation.Bar.OpenAt, Status: "provisional_only", LocalRevision: u.LocalRevision, LocalKnownAt: u.KnownAt}
			i++
		case i == len(local) || v.Bars[j].Bar.OpenAt < local[i].Observation.Bar.OpenAt:
			o := v.Bars[j]
			diff = MinuteDifference{OpenAt: o.Bar.OpenAt, Status: "reference_only", ReferenceRevision: o.Revision, ReferenceCommitID: o.CommitID}
			j++
		default:
			u, o := local[i], v.Bars[j]
			fields := differentOHLCV(u.Observation.Bar, o.Bar)
			status := "match"
			if len(fields) > 0 {
				status = "mismatch"
			}
			diff = MinuteDifference{OpenAt: o.Bar.OpenAt, Status: status, Fields: fields, LocalRevision: u.LocalRevision, LocalKnownAt: u.KnownAt, ReferenceRevision: o.Revision, ReferenceCommitID: o.CommitID}
			i++
			j++
		}
		out.Differences = append(out.Differences, diff)
	}
	return out, nil
}

// Observations have already passed decimal validation. Compare numeric values,
// not formatting, and never use floating point for price equality.
func differentOHLCV(a, b hub.Bar) []string {
	var out []string
	for _, v := range []struct{ name, x, y string }{{"open", a.Open, b.Open}, {"high", a.High, b.High}, {"low", a.Low, b.Low}, {"close", a.Close, b.Close}} {
		x, _ := new(big.Rat).SetString(v.x)
		y, _ := new(big.Rat).SetString(v.y)
		if x.Cmp(y) != 0 {
			out = append(out, v.name)
		}
	}
	if a.Volume != b.Volume {
		out = append(out, "volume")
	}
	return out
}
