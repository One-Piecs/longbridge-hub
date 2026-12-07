// Package storage defines a durable, provider-scoped bar repository.
package storage

import (
	"encoding/json"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"math/big"
	"regexp"
)

// Basis includes calendar, adjustment and aggregation rule versions. Scope
// is an opaque entitlement/account namespace, never a credential.
type Dataset struct {
	Symbol     string `json:"symbol"`
	Period     string `json:"period"`
	Session    string `json:"session"`
	Adjustment string `json:"adjustment"`
	Source     string `json:"source"`
	Scope      string `json:"scope"`
	Basis      string `json:"basis"`
}

func (d Dataset) Key() (string, error) {
	q, e := hub.Validate(hub.Query{Symbol: d.Symbol, Period: d.Period, Adjustment: d.Adjustment, Session: d.Session, Count: 1})
	if e != nil {
		return "", e
	}
	d.Symbol = q.Symbol
	if d.Source == "" || d.Scope == "" || d.Basis == "" || len(d.Source) > 64 || len(d.Scope) > 128 || len(d.Basis) > 128 {
		return "", hub.ErrInvalid
	}
	b, e := json.Marshal(d)
	return string(b), e
}

type Observation struct {
	Bar        hub.Bar `json:"bar"`
	ReceivedAt int64   `json:"received_at"`
	Revision   int64   `json:"revision"`
	CommitID   int64   `json:"commit_id"`
}

var decimal = regexp.MustCompile(`^[0-9]+(\.[0-9]+)?$`)

func (o Observation) Validate() error {
	b := o.Bar
	if b.OpenAt <= 0 || o.ReceivedAt <= 0 || b.Volume < 0 {
		return hub.ErrInvalid
	}
	if b.CloseAt != nil && *b.CloseAt <= b.OpenAt {
		return hub.ErrInvalid
	}
	if b.Confirmed != nil && *b.Confirmed && (b.CloseAt == nil || *b.CloseAt > o.ReceivedAt) {
		return hub.ErrInvalid
	}
	vals := make([]*big.Rat, 0, 4)
	for _, s := range []string{b.Open, b.High, b.Low, b.Close} {
		if len(s) > 80 || !decimal.MatchString(s) {
			return hub.ErrInvalid
		}
		v, ok := new(big.Rat).SetString(s)
		if !ok || v.Sign() <= 0 {
			return hub.ErrInvalid
		}
		vals = append(vals, v)
	}
	if vals[1].Cmp(vals[0]) < 0 || vals[1].Cmp(vals[3]) < 0 || vals[2].Cmp(vals[0]) > 0 || vals[2].Cmp(vals[3]) > 0 {
		return hub.ErrInvalid
	}
	return nil
}

type Event struct {
	ID          int64       `json:"event_id"`
	Dataset     Dataset     `json:"dataset"`
	Type        string      `json:"type"`
	Observation Observation `json:"observation"`
}
