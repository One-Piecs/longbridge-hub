package historysync

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

const forwardRequestBasis = "provider-forward-request-v1"
const ForwardBasisPrefix = "provider-forward-v1:"

// ForwardSnapshot is one complete response to a bounded date request, not a
// complete trading range or an authoritative factor curve. Never stitch snapshots.
type ForwardSnapshot struct {
	Dataset    storage.Dataset       `json:"dataset"`
	Interval   storage.Interval      `json:"interval"`
	CapturedAt int64                 `json:"captured_at"`
	Evidence   string                `json:"evidence"`
	Bars       []storage.Observation `json:"bars"`
}

type forwardPageSource struct{ date *DateSource }

func (s forwardPageSource) FetchPage(ctx context.Context, d storage.Dataset, want storage.Interval, limit int) (Page, error) {
	return s.date.fetchPage(ctx, d, want, limit, "forward", true)
}

// ForwardCapture uses the existing owner's persistent history budget ledger.
// The private request namespace is never exposed as a persistable dataset.
// No history engine, coverage promotion, retry, or new upstream owner.
type ForwardCapture struct {
	source *GuardedSource
	scope  string
	now    func() time.Time
}

func NewForwardCapture(fetch DateFetch, cfg GuardConfig, ledger BudgetLedger) (*ForwardCapture, error) {
	d, err := NewDateSource(fetch, cfg.Scope, forwardRequestBasis)
	if err != nil {
		return nil, err
	}
	g, err := NewPersistentGuardedSource(forwardPageSource{d}, cfg, ledger)
	if err != nil {
		return nil, err
	}
	return &ForwardCapture{g, cfg.Scope, time.Now}, nil
}
func (c *ForwardCapture) Capture(ctx context.Context, symbol, period string, want storage.Interval, limit int) (ForwardSnapshot, error) {
	d := storage.Dataset{Symbol: symbol, Period: period, Session: "regular", Adjustment: "forward", Source: "longbridge", Scope: c.scope, Basis: forwardRequestBasis}
	if period != "1m" && period != "1d" {
		return ForwardSnapshot{}, hub.ErrUnsupported
	}
	p, err := c.source.FetchPage(ctx, d, want, limit)
	if err != nil {
		return ForwardSnapshot{}, err
	}
	if err = ctx.Err(); err != nil {
		return ForwardSnapshot{}, err
	}
	v := ForwardSnapshot{Dataset: p.Dataset, Interval: want, CapturedAt: c.now().UnixMilli(), Evidence: p.Coverage.Evidence, Bars: p.Bars}
	basis, err := v.identity()
	if err != nil {
		return ForwardSnapshot{}, err
	}
	v.Dataset.Basis = basis
	return v, nil
}
func (v ForwardSnapshot) identity() (string, error) {
	if _, err := v.Dataset.Key(); err != nil {
		return "", err
	}
	d := v.Dataset
	symbol, _ := hub.Normalize(d.Symbol)
	if d.Symbol != symbol || d.Source != "longbridge" || d.Adjustment != "forward" || d.Session != "regular" || (d.Period != "1m" && d.Period != "1d") || v.Interval.Start < 0 || v.Interval.End <= v.Interval.Start || v.CapturedAt < v.Interval.End || v.Evidence == "" || len(v.Evidence) > 4096 || v.Bars == nil || len(v.Bars) >= 1000 {
		return "", hub.ErrInvalid
	}
	var prev int64
	for _, o := range v.Bars {
		at := o.Bar.OpenAt
		if o.Validate() != nil || at <= prev || at < v.Interval.Start || at >= v.Interval.End || o.ReceivedAt < at || o.ReceivedAt > v.CapturedAt || o.Bar.CloseAt != nil || o.Bar.Confirmed != nil || o.Revision != 0 || o.CommitID != 0 {
			return "", hub.ErrInvalid
		}
		prev = at
	}
	v.Dataset.Basis = forwardRequestBasis
	raw, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	h := sha256.Sum256(raw)
	return ForwardBasisPrefix + hex.EncodeToString(h[:]), nil
}

// Validate checks content identity and actual local acquisition cutoff. It does
// not prove provider authority or historical availability before capture.
func (v ForwardSnapshot) Validate(asOf time.Time) error {
	if !strings.HasPrefix(v.Dataset.Basis, ForwardBasisPrefix) || v.CapturedAt > asOf.UnixMilli() {
		return hub.ErrInvalid
	}
	b, err := v.identity()
	if err != nil {
		return err
	}
	if b != v.Dataset.Basis {
		return hub.ErrInvalid
	}
	return nil
}
