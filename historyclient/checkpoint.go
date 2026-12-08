package historyclient

import (
	"encoding/json"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

// MaxCheckpointBytes bounds the local Go serialization, not total heap usage.
const MaxCheckpointBytes = 8 << 20

// Validate checks structural identity and observations, not server freshness or
// coverage. A persisted checkpoint must still be resumed against the server.
func (p Checkpoint) Validate() error {
	d, err := normalize(p.Dataset)
	if err != nil || d != p.Dataset || !validRange(p.Interval) || p.Bars == nil || len(p.Bars) > 10000 {
		return hub.ErrInvalid
	}
	c, err := cursor(d, p.Cursor, false)
	if err != nil {
		return err
	}
	var prev int64 = -1
	for _, o := range p.Bars {
		at := o.Bar.OpenAt
		if at <= prev || at < p.Interval.Start || at >= p.Interval.End || o.Validate() != nil || o.Revision <= 0 || o.CommitID <= 0 || c.EventID == 0 {
			return ErrProtocol
		}
		prev = at
	}
	return nil
}

// EncodeCheckpoint is a versioned local Go format (not the HTTP wire format).
// Numeric int64 fields must not be round-tripped through JavaScript Number.
func EncodeCheckpoint(p Checkpoint) ([]byte, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(struct {
		Version int        `json:"version"`
		State   Checkpoint `json:"state"`
	}{1, p})
	if err != nil {
		return nil, err
	}
	if len(raw) > MaxCheckpointBytes {
		return nil, ErrLimit
	}
	return raw, nil
}
func DecodeCheckpoint(raw []byte) (Checkpoint, error) {
	if len(raw) > MaxCheckpointBytes {
		return Checkpoint{}, ErrLimit
	}
	var v struct {
		Version int        `json:"version"`
		State   Checkpoint `json:"state"`
	}
	if err := json.Unmarshal(raw, &v); err != nil || v.Version != 1 {
		return Checkpoint{}, ErrProtocol
	}
	if err := v.State.Validate(); err != nil {
		return Checkpoint{}, err
	}
	return v.State, nil
}
