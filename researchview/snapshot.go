package researchview

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

const MaxSnapshotBytes = 8 << 20

// SnapshotSpec retains reconstructable source evidence, not just projected prices.
// Exactly one mode is selected: a raw pin, a raw pin with registered factors,
// or an independent provider-forward capture. AsOf is the research cutoff.
type SnapshotSpec struct {
	AsOf     int64                        `json:"as_of"`
	Raw      storage.Dataset              `json:"raw_dataset"`
	Interval storage.Interval             `json:"interval"`
	Pin      *storage.SnapshotCursor      `json:"pin,omitempty"`
	Rows     []storage.Observation        `json:"rows,omitempty"`
	Factor   *adjustment.Record           `json:"factor,omitempty"`
	Provider *historysync.ForwardSnapshot `json:"provider,omitempty"`
}

type snapshotEnvelope struct {
	Version int          `json:"version"`
	InputID string       `json:"input_id"`
	Spec    SnapshotSpec `json:"spec"`
}

// Snapshot owns a canonical encoding. ID binds all source evidence and cutoff;
// InputID identifies the reconstructed analytical input. Neither is a signature.
type Snapshot struct {
	id      string
	encoded []byte
	asOf    int64
	input   Input
}

func (s Snapshot) ID() string    { return s.id }
func (s Snapshot) AsOf() int64   { return s.asOf }
func (s Snapshot) Bytes() []byte { return bytes.Clone(s.encoded) }

func buildSnapshotInput(s SnapshotSpec) (Input, error) {
	if s.AsOf <= 0 {
		return Input{}, hub.ErrInvalid
	}
	now := time.UnixMilli(s.AsOf)
	if s.Provider != nil {
		if s.Raw != (storage.Dataset{}) || s.Interval != (storage.Interval{}) || s.Pin != nil || len(s.Rows) != 0 || s.Factor != nil {
			return Input{}, hub.ErrInvalid
		}
		return ProviderForward(*s.Provider, now)
	}
	if s.Pin == nil {
		return Input{}, hub.ErrInvalid
	}
	if s.Factor != nil {
		return Forward(*s.Factor, s.Raw, s.Interval, *s.Pin, s.Rows, now)
	}
	return Raw(s.Raw, s.Interval, *s.Pin, s.Rows, now)
}

// Seal validates and detaches source data. It does not certify source authority,
// completeness, or that a caller-supplied pin was actually available at AsOf.
func Seal(s SnapshotSpec) (Snapshot, error) {
	i, err := buildSnapshotInput(s)
	if err != nil {
		return Snapshot{}, err
	}
	if s.Provider == nil {
		s.Raw.Symbol, _ = hub.Normalize(s.Raw.Symbol)
	}
	raw, err := json.Marshal(snapshotEnvelope{1, i.ID(), s})
	if err != nil {
		return Snapshot{}, err
	}
	if len(raw) > MaxSnapshotBytes {
		return Snapshot{}, hub.ErrCapacity
	}
	return DecodeSnapshot(raw)
}

// DecodeSnapshot re-runs the original constructors instead of trusting cached
// projections. Exact canonical encoding and derived input identity are checked.
func DecodeSnapshot(raw []byte) (Snapshot, error) {
	if len(raw) > MaxSnapshotBytes {
		return Snapshot{}, hub.ErrCapacity
	}
	var e snapshotEnvelope
	if json.Unmarshal(raw, &e) != nil || e.Version != 1 {
		return Snapshot{}, hub.ErrInvalid
	}
	canonical, err := json.Marshal(e)
	if err != nil || !bytes.Equal(raw, canonical) {
		return Snapshot{}, hub.ErrInvalid
	}
	i, err := buildSnapshotInput(e.Spec)
	if err != nil {
		return Snapshot{}, err
	}
	if e.InputID != i.ID() {
		return Snapshot{}, hub.ErrInvalid
	}
	h := sha256.Sum256(raw)
	return Snapshot{id: hex.EncodeToString(h[:]), encoded: bytes.Clone(raw), asOf: e.Spec.AsOf, input: i}, nil
}

// Replay returns the exact sealed input, never a reconstruction of an earlier
// point in time. Export on Input returns detached rows.
func (s Snapshot) Replay(asOf time.Time) (Input, error) {
	if s.id == "" || asOf.UnixMilli() < s.asOf {
		return Input{}, hub.ErrInvalid
	}
	return s.input, nil
}
