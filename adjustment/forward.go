// Package adjustment projects raw prices with explicitly supplied factor snapshots.
// It does not fetch corporate actions or establish their authority/completeness.
package adjustment

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math/big"
	"regexp"
	"strings"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

const MaxBands = 4096

var decimal = regexp.MustCompile(`^[0-9]+(\.[0-9]+)?$`)

// Band supplies a positive price multiplier for raw bar open labels in a
// half-open range. The caller must establish the multiplier for the whole bar.
type Band struct {
	Interval storage.Interval `json:"interval"`
	Factor   string           `json:"factor"`
}

// FactorSet is one explicit forward-adjustment snapshot. Interval.End is its
// exclusive anchor; its last band must be unadjusted (factor 1). KnownAt is
// when the entire set became available, not a corporate-action effective date.
// Source and Evidence identify the caller's factor input, not a verification.
type FactorSet struct {
	Raw      storage.Dataset  `json:"raw_dataset"`
	Interval storage.Interval `json:"interval"`
	KnownAt  int64            `json:"known_at"`
	Source   string           `json:"factor_source"`
	Evidence string           `json:"evidence"`
	Bands    []Band           `json:"bands"`
}

// ProjectedBar retains raw provenance and adoption cutoff. Derived bars have
// no independent confirmation or durable revision/commit identity.
type ProjectedBar struct {
	Bar     hub.Bar             `json:"bar"`
	Raw     storage.Observation `json:"raw"`
	Factor  string              `json:"factor"`
	KnownAt int64               `json:"known_at"`
}
type View struct {
	Dataset  storage.Dataset  `json:"dataset"`
	Factors  FactorSet        `json:"factors"`
	Interval storage.Interval `json:"interval"`
	AsOf     int64            `json:"as_of"`
	Bars     []ProjectedBar   `json:"bars"`
}

func canonicalDecimal(s string) string {
	s = strings.TrimLeft(s, "0")
	if strings.Contains(s, ".") {
		s = strings.TrimRight(strings.TrimRight(s, "0"), ".")
	}
	if s == "" || s[0] == '.' {
		s = "0" + s
	}
	return s
}
func positive(s string) bool {
	return len(s) <= 80 && decimal.MatchString(s) && canonicalDecimal(s) != "0"
}
func scale(s string) int {
	if i := strings.IndexByte(s, '.'); i >= 0 {
		return len(s) - i - 1
	}
	return 0
}
func product(a, b string) (string, error) {
	x, _ := new(big.Rat).SetString(a)
	y, _ := new(big.Rat).SetString(b)
	// Both inputs are finite decimals: the sum of scales is exact, no rounding.
	v := canonicalDecimal(x.Mul(x, y).FloatString(scale(a) + scale(b)))
	if !positive(v) {
		return "", hub.ErrUnsupported
	}
	return v, nil
}

func normalize(f FactorSet) (FactorSet, string, error) {
	if _, err := f.Raw.Key(); err != nil {
		return FactorSet{}, "", err
	}
	f.Raw.Symbol, _ = hub.Normalize(f.Raw.Symbol)
	if f.Raw.Source != "longbridge" || f.Raw.Basis != "date-v1" || f.Raw.Adjustment != "none" || (f.Raw.Session != "regular" && !(f.Raw.Session == "all" && f.Raw.Period == "1m" && strings.HasSuffix(f.Raw.Symbol, ".US"))) || (f.Raw.Period != "1m" && f.Raw.Period != "1d" && f.Raw.Period != "1w" && f.Raw.Period != "1M") {
		return FactorSet{}, "", hub.ErrUnsupported
	}
	if f.Interval.Start < 0 || f.Interval.End <= f.Interval.Start || f.KnownAt < f.Interval.End || f.Source == "" || len(f.Source) > 64 || f.Evidence == "" || len(f.Evidence) > 1024 || len(f.Bands) < 1 || len(f.Bands) > MaxBands {
		return FactorSet{}, "", hub.ErrInvalid
	}
	f.Bands = append([]Band(nil), f.Bands...)
	end := f.Interval.Start
	for i, b := range f.Bands {
		if b.Interval.Start != end || b.Interval.End <= end || b.Interval.End > f.Interval.End || !positive(b.Factor) {
			return FactorSet{}, "", hub.ErrInvalid
		}
		f.Bands[i].Factor = canonicalDecimal(b.Factor)
		end = b.Interval.End
	}
	if end != f.Interval.End || f.Bands[len(f.Bands)-1].Factor != "1" {
		return FactorSet{}, "", hub.ErrInvalid
	}
	raw, err := json.Marshal(f)
	if err != nil {
		return FactorSet{}, "", err
	}
	h := sha256.Sum256(raw)
	return f, "forward-factor-v1:" + hex.EncodeToString(h[:]), nil
}

// ProjectForward is a read-only bounded projection. Factor coverage is not bar
// coverage. The caller must supply the actual source identity and point-in-time
// rows, not relabel them. A snapshot obtained later cannot be used at an earlier asOf, even
// for effective dates in the past. Volume and raw timestamps are unchanged.
func ProjectForward(f FactorSet, raw storage.Dataset, want storage.Interval, rows []storage.Observation, asOf time.Time) (View, error) {
	f, basis, err := normalize(f)
	if err != nil {
		return View{}, err
	}
	key, err := raw.Key()
	if err != nil {
		return View{}, err
	}
	expected, _ := f.Raw.Key()
	if key != expected {
		return View{}, hub.ErrInvalid
	}
	ms := asOf.UnixMilli()
	if want.Start < f.Interval.Start || want.End <= want.Start || want.End > f.Interval.End || f.KnownAt > ms {
		return View{}, hub.ErrInvalid
	}
	if len(rows) > 10000 {
		return View{}, hub.ErrCapacity
	}
	d := f.Raw
	d.Adjustment, d.Basis = "forward", basis
	if _, err = d.Key(); err != nil {
		return View{}, err
	}
	v := View{Dataset: d, Factors: f, Interval: want, AsOf: ms, Bars: make([]ProjectedBar, 0, len(rows))}
	j := 0
	var prev, prevClose int64
	long := raw.Period == "1w" || raw.Period == "1M"
	for _, o := range rows {
		at := o.Bar.OpenAt
		if o.Validate() != nil || o.Revision <= 0 || o.CommitID <= 0 || at <= prev || at < want.Start || at >= want.End || o.ReceivedAt < at || o.ReceivedAt > ms {
			return View{}, hub.ErrInvalid
		}
		for at >= f.Bands[j].Interval.End {
			j++
		}
		band := f.Bands[j]
		// For a native long-period bar the owner must supply its actual
		// closing boundary. Unknown, overlapping, still-open or crossing
		// factor-band bars cannot be projected with a scalar multiplier.
		if long {
			if o.Bar.CloseAt == nil || *o.Bar.CloseAt > o.ReceivedAt || at < prevClose {
				return View{}, hub.ErrUnsupported
			}
			prevClose = *o.Bar.CloseAt
		}
		if o.Bar.CloseAt != nil && *o.Bar.CloseAt > band.Interval.End {
			return View{}, hub.ErrUnsupported
		}
		// Clone raw pointers; the derived bar also owns its boundary pointer.
		if o.Bar.CloseAt != nil {
			x := *o.Bar.CloseAt
			o.Bar.CloseAt = &x
		}
		if o.Bar.Confirmed != nil {
			x := *o.Bar.Confirmed
			o.Bar.Confirmed = &x
		}
		b := o.Bar
		b.Confirmed = nil
		if b.CloseAt != nil {
			x := *b.CloseAt
			b.CloseAt = &x
		}
		for _, p := range []*string{&b.Open, &b.High, &b.Low, &b.Close} {
			*p, err = product(*p, band.Factor)
			if err != nil {
				return View{}, err
			}
		}
		v.Bars = append(v.Bars, ProjectedBar{Bar: b, Raw: o, Factor: band.Factor, KnownAt: max(f.KnownAt, o.ReceivedAt)})
		prev = at
	}
	return v, nil
}
