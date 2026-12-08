// Package compat projects persisted observations to legacy display formats.
// It never fetches, confirms, adjusts, or relabels data.
package compat

import (
	"encoding/json"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

const maxSafeInteger int64 = 9007199254740991

// Candle uses the V2 JSON candle shape, with explicit UNKNOWN quality and
// exact V3 observation metadata. It is a cache projection, not V2 upstream data.
type Candle struct {
	Time        int64            `json:"time"`
	Timestamp   string           `json:"timestamp"`
	Open        json.Number      `json:"open"`
	High        json.Number      `json:"high"`
	Low         json.Number      `json:"low"`
	Close       json.Number      `json:"close"`
	Volume      int64            `json:"volume"`
	Turnover    *float64         `json:"turnover"`
	Session     string           `json:"session"`
	Quality     string           `json:"quality"`
	Observation ExactObservation `json:"observation"`
}

// ExactObservation preserves decimal prices and durable IDs on the wire.
type ExactObservation struct {
	Bar        hub.Bar `json:"bar"`
	ReceivedAt int64   `json:"received_at"`
	Revision   string  `json:"revision"`
	CommitID   string  `json:"commit_id"`
}

func decimalNumber(s string) json.Number {
	s = strings.TrimLeft(s, "0")
	if s == "" || s[0] == '.' {
		s = "0" + s
	}
	return json.Number(s)
}

func copyObservation(o storage.Observation) storage.Observation {
	if o.Bar.CloseAt != nil {
		v := *o.Bar.CloseAt
		o.Bar.CloseAt = &v
	}
	if o.Bar.Confirmed != nil {
		v := *o.Bar.Confirmed
		o.Bar.Confirmed = &v
	}
	return o
}

// V2Candle rejects second or safe-integer loss. Numeric prices preserve their
// decimal JSON representation; legacy float clients can still round them.
func V2Candle(o storage.Observation) (Candle, error) {
	if o.Validate() != nil || o.Revision <= 0 || o.CommitID <= 0 || o.ReceivedAt < o.Bar.OpenAt {
		return Candle{}, hub.ErrInvalid
	}
	b := o.Bar
	if b.OpenAt%1000 != 0 || b.Volume > maxSafeInteger || time.UnixMilli(b.OpenAt).UTC().Year() > 9999 {
		return Candle{}, hub.ErrUnsupported
	}
	q := "UNKNOWN"
	if b.Confirmed != nil {
		q = "PROVISIONAL"
		if *b.Confirmed {
			q = "CONFIRMED"
		}
	}
	return Candle{Time: b.OpenAt / 1000, Timestamp: time.UnixMilli(b.OpenAt).UTC().Format(time.RFC3339), Open: decimalNumber(b.Open), High: decimalNumber(b.High), Low: decimalNumber(b.Low), Close: decimalNumber(b.Close), Volume: b.Volume, Session: "Unknown", Quality: q, Observation: ExactObservation{copyObservation(o).Bar, o.ReceivedAt, strconv.FormatInt(o.Revision, 10), strconv.FormatInt(o.CommitID, 10)}}, nil
}

// DisplayBar mirrors OpenBar's minute display fields, keeping the exact
// observation as a sidecar. V is raw provider volume, not a verified unit.
type DisplayBar struct {
	T             int64
	O, H, L, C, V float64
	Session       string
	Finality      uint8 // 0 unknown, 1 provisional, 2 confirmed
	Observation   storage.Observation
}
type DisplayView struct {
	Dataset    storage.Dataset
	VolumeUnit string
	Bars       []DisplayBar
}

// OpenBarMinutes projects only US/HK unadjusted regular minute bars. A-share
// volume scaling and non-minute timestamp conventions need separate evidence.
// This is display-only: no analysis readiness or historical coverage claim.
func OpenBarMinutes(d storage.Dataset, rows []storage.Observation) (DisplayView, error) {
	if _, e := d.Key(); e != nil {
		return DisplayView{}, e
	}
	d.Symbol, _ = hub.Normalize(d.Symbol)
	if d.Source != "longbridge" || d.Basis != "date-v1" || d.Period != "1m" || d.Adjustment != "none" || d.Session != "regular" || (!strings.HasSuffix(d.Symbol, ".US") && !strings.HasSuffix(d.Symbol, ".HK")) {
		return DisplayView{}, hub.ErrUnsupported
	}
	if len(rows) > 10000 {
		return DisplayView{}, hub.ErrCapacity
	}
	v := DisplayView{Dataset: d, VolumeUnit: "provider_raw", Bars: make([]DisplayBar, 0, len(rows))}
	var prev int64
	for _, o := range rows {
		b := o.Bar
		if o.Validate() != nil || o.Revision <= 0 || o.CommitID <= 0 || o.ReceivedAt < b.OpenAt || b.OpenAt <= prev {
			return DisplayView{}, hub.ErrInvalid
		}
		if b.Volume > maxSafeInteger {
			return DisplayView{}, hub.ErrUnsupported
		}
		var p [4]float64
		for i, s := range []string{b.Open, b.High, b.Low, b.Close} {
			n, e := strconv.ParseFloat(s, 64)
			if e != nil || n <= 0 || math.IsInf(n, 0) || math.IsNaN(n) {
				return DisplayView{}, hub.ErrUnsupported
			}
			p[i] = n
		}
		var finality uint8
		if b.Confirmed != nil {
			finality = 1
			if *b.Confirmed {
				finality = 2
			}
		}
		v.Bars = append(v.Bars, DisplayBar{T: b.OpenAt, O: p[0], H: p[1], L: p[2], C: p[3], V: float64(b.Volume), Finality: finality, Observation: copyObservation(o)})
		prev = b.OpenAt
	}
	return v, nil
}
