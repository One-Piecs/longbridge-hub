package storage

import (
	"context"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

// RepairPage is a current, dataset-scoped diagnostic view, not a durable
// change cursor. Task status reflects the last attempt, not live coverage.
type RepairPage struct {
	Tasks     []RepairTask `json:"tasks"`
	NextAfter *int64       `json:"next_after,omitempty"`
}

func (s *Store) RepairsForDataset(ctx context.Context, d Dataset, after int64, limit int) (RepairPage, error) {
	var out RepairPage
	key, err := d.Key()
	if err != nil {
		return out, err
	}
	if d.Source != "longbridge" || d.Basis != "date-v1" || d.Period != "1m" || d.Session != "regular" || d.Adjustment != "none" {
		return out, hub.ErrUnsupported
	}
	if after < 0 || limit < 1 || limit > 1000 {
		return out, hub.ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.QueryContext(ctx, repairSelect+" WHERE d.identity=? AND r.id>? ORDER BY r.id LIMIT ?", key, after, limit+1)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	out.Tasks = []RepairTask{}
	for rows.Next() {
		t, e := scanRepair(rows)
		if e != nil {
			return RepairPage{}, e
		}
		out.Tasks = append(out.Tasks, t)
	}
	if err = rows.Err(); err != nil {
		return RepairPage{}, err
	}
	if len(out.Tasks) > limit {
		next := out.Tasks[limit-1].ID
		out.NextAfter = &next
		out.Tasks = out.Tasks[:limit]
	}
	return out, nil
}
