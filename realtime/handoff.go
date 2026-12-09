package realtime

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/calendar"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

var ErrHandoff = errors.New("minute handoff unavailable")

// Handoff isolates a historical seed from an already acknowledged normalized
// trade subscription. It cannot attest to provider delivery or trade identity.
// One instance per subscription epoch; reconnect must create a new instance.
type Handoff struct {
	mu                          sync.Mutex
	stream                      *Stream
	ref                         storage.Dataset
	window                      storage.Interval
	boundary                    int64
	seed                        []storage.Observation
	seedReady, loading, revoked bool
	ignored                     uint64
}

type HandoffSnapshot struct {
	Reference             storage.Dataset
	SeedInterval          storage.Interval
	Seed                  []storage.Observation
	Boundary              int64
	SeedReady             bool
	Revoked               bool
	IgnoredBeforeBoundary uint64
	Provisional           StreamSnapshot
}

// Start after the caller has observed a subscription ACK. The next full
// minute is the disjoint boundary; never join a partial minute by assuming
// a history receipt identifies the last included trade.
func NewHandoff(d storage.Dataset, c *calendar.Calendar, epoch uint64, cfg StreamConfig, ack time.Time, seedMinutes int) (*Handoff, error) {
	ms := ack.UnixMilli()
	if d.Source != "longbridge" || seedMinutes < 1 || seedMinutes > 120 || ms <= int64(seedMinutes)*60000 || ms > math.MaxInt64-60000 {
		return nil, hub.ErrInvalid
	}
	s, e := NewStream(d, c, epoch, cfg)
	if e != nil {
		return nil, e
	}
	if e = s.Advance(ack); e != nil {
		return nil, e
	}
	boundary := ms/60000*60000 + 60000
	ref := s.dataset
	ref.Basis = "date-v1"
	return &Handoff{stream: s, ref: ref, window: storage.Interval{Start: boundary - int64(seedMinutes)*60000, End: boundary}, boundary: boundary}, nil
}

// Apply retains eligible post-boundary trades while a seed read is in flight.
// Pre-boundary events never enter the accumulator. Failure revokes display
// admission for the whole epoch; no hidden retry or history writes.
func (h *Handoff) Apply(epoch uint64, t Trade, now time.Time) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.applyLocked(epoch, t, now)
}

// applyBatch holds publication admission across the entire batch. Partial
// mutation on failure is quarantined by revocation, never published.
func (h *Handoff) applyBatch(epoch uint64, trades []Trade, now time.Time) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if epoch != h.stream.epoch {
		return ErrEpoch
	}
	if h.revoked {
		return ErrHandoff
	}
	if e := h.stream.Advance(now); e != nil {
		h.revoked = true
		return e
	}
	for _, t := range trades {
		if e := h.applyLocked(epoch, t, now); e != nil {
			h.revoked = true
			return e
		}
	}
	return nil
}

func (h *Handoff) applyLocked(epoch uint64, t Trade, now time.Time) error {
	if epoch != h.stream.epoch {
		return ErrEpoch
	}
	if h.revoked {
		return ErrHandoff
	}
	if t.EventAt <= 0 || t.ReceivedAt < t.EventAt || t.ReceivedAt > now.UnixMilli() {
		h.revoked = true
		_ = h.stream.MarkGap(epoch, "invalid_receipt")
		return hub.ErrInvalid
	}
	if e := h.stream.Advance(now); e != nil {
		h.revoked = true
		return e
	}
	if t.EventAt < h.boundary {
		h.ignored++
		return nil
	}
	_, e := h.stream.Apply(epoch, t, now)
	if e != nil {
		h.revoked = true
	}
	return e
}

func (h *Handoff) MarkGap(epoch uint64, reason string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if e := h.stream.MarkGap(epoch, reason); e != nil {
		return e
	}
	h.revoked = true
	return nil
}

// LoadSeed may block on local SQLite; never hold the handoff lock during IO.
// The reader is called once, after the boundary, for a bounded disjoint
// reference interval. A seed is not a pinned revision cursor or completeness
// certificate. Reject any truncated, future, malformed or overlapping row.
// Observation receipts must be known by the caller's supplied cutoff.
func (h *Handoff) LoadSeed(ctx context.Context, r ReferenceReader, epoch uint64, asOf time.Time) error {
	h.mu.Lock()
	if epoch != h.stream.epoch {
		h.mu.Unlock()
		return ErrEpoch
	}
	if r == nil || h.revoked || h.loading || h.seedReady || asOf.UnixMilli() < h.boundary {
		h.mu.Unlock()
		return ErrHandoff
	}
	// Advance to the read cutoff before releasing the lock. A later
	// snapshot cannot report a time before the newly admitted seed.
	if e := h.stream.Advance(asOf); e != nil {
		h.revoked = true
		h.mu.Unlock()
		return e
	}
	h.loading = true
	h.mu.Unlock()
	v, e := r.View(ctx, h.ref, h.window, 120)
	if e == nil {
		e = ctx.Err()
	}
	var seed []storage.Observation
	if e == nil {
		if v.NextFrom != nil || len(v.Bars) > 120 {
			e = ErrReferenceTruncated
		} else {
			seed = make([]storage.Observation, 0, len(v.Bars))
			var prev int64
			for _, o := range v.Bars {
				at := o.Bar.OpenAt
				if at <= prev || at < h.window.Start || at >= h.boundary || at%60000 != 0 || o.ReceivedAt < at || o.ReceivedAt > asOf.UnixMilli() || o.Revision <= 0 || o.CommitID <= 0 || o.Validate() != nil || (o.Bar.CloseAt != nil && *o.Bar.CloseAt != at+60000) {
					e = hub.ErrInvalid
					break
				}
				prev = at
				seed = append(seed, cloneSeedObservation(o))
			}
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.loading = false
	if h.revoked {
		return ErrHandoff
	}
	if e != nil {
		h.revoked = true
		return e
	}
	if e = ctx.Err(); e != nil {
		h.revoked = true
		return e
	}
	if h.stream.Snapshot().DiscardedMinutes > 0 {
		h.revoked = true
		return ErrHandoff
	}
	h.seed = seed
	h.seedReady = true
	return nil
}

func cloneSeedObservation(o storage.Observation) storage.Observation {
	return cloneUpdate(MinuteUpdate{Observation: o}).Observation
}

// Snapshot atomically admits both disjoint layers. Before seed admission,
// after a discontinuity, or after retained data has already been evicted
// before admission, no provisional minutes are published. Callers must
// consume Seed and Provisional separately and reconcile against later history.
func (h *Handoff) Snapshot(now time.Time) HandoffSnapshot {
	h.mu.Lock()
	defer h.mu.Unlock()
	if e := h.stream.Advance(now); e != nil {
		h.revoked = true
	}
	v := h.stream.Snapshot()
	if !h.seedReady && v.DiscardedMinutes > 0 {
		h.revoked = true
	}
	out := HandoffSnapshot{Reference: h.ref, SeedInterval: h.window, Boundary: h.boundary, SeedReady: h.seedReady, Revoked: h.revoked, IgnoredBeforeBoundary: h.ignored, Provisional: v}
	if h.seedReady {
		out.Seed = make([]storage.Observation, 0, len(h.seed))
		for _, o := range h.seed {
			out.Seed = append(out.Seed, cloneSeedObservation(o))
		}
	}
	if !h.seedReady || h.revoked || v.RepairRequired {
		out.Provisional.Minutes = []MinuteUpdate{}
	}
	return out
}
