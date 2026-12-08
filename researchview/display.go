package researchview

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

// DisplayBundle is a portable, exact-price display projection of one archived
// input. Keep the sealed source evidence in the archive. The transport digest
// must be pinned separately by the receiving owner; it is not a signature.
// Numeric int64 fields are for typed Go readers, not JavaScript Number.
type DisplayBundle struct {
	Version    int              `json:"version"`
	SnapshotID string           `json:"snapshot_id"`
	InputID    string           `json:"input_id"`
	Dataset    storage.Dataset  `json:"dataset"`
	Interval   storage.Interval `json:"interval"`
	AsOf       int64            `json:"as_of"`
	SavedAt    int64            `json:"saved_at"`
	Coverage   string           `json:"coverage"`
	VolumeUnit string           `json:"volume_unit"`
	Rows       []Row            `json:"rows"`
}

// EncodeDisplay supports forward-adjusted US/HK regular minute charts only.
// It does not infer finality, volume units, coverage or analysis readiness.
// All rows are available to the receiver no earlier than archive registration.
func (r ArchivedSnapshot) EncodeDisplay(asOf time.Time) ([]byte, error) {
	if r.SavedAt < r.Snapshot.AsOf() || r.SavedAt <= 0 {
		return nil, hub.ErrInvalid
	}
	i, err := r.Replay(asOf)
	if err != nil {
		return nil, err
	}
	d, w, rows := i.Export()
	if d.Source != "longbridge" || d.Adjustment != "forward" || d.Period != "1m" || d.Session != "regular" || (!strings.HasSuffix(d.Symbol, ".US") && !strings.HasSuffix(d.Symbol, ".HK")) {
		return nil, hub.ErrUnsupported
	}
	for _, row := range rows {
		if row.Bar.Volume > 9007199254740991 || row.Bar.Confirmed != nil || row.KnownAt > r.Snapshot.AsOf() {
			return nil, hub.ErrUnsupported
		}
	}
	raw, err := json.Marshal(DisplayBundle{1, r.Snapshot.ID(), i.ID(), d, w, r.Snapshot.AsOf(), r.SavedAt, "unknown", "provider_raw", rows})
	if err != nil {
		return nil, err
	}
	if len(raw) > MaxSnapshotBytes {
		return nil, hub.ErrCapacity
	}
	return raw, nil
}
