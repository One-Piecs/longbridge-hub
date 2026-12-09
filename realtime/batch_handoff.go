package realtime

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/calendar"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

const MaxBatchTrades = 1024
const batchDigestLimit = 4096

var ErrBatchOrder = errors.New("unverified trade batch order")
var ErrTradeEligibility = errors.New("trade eligibility not established")

// Candidate wire identity, not an exchange execution ID. This experiment
// requires externally established batch identity/order before live admission.
type BatchTrade struct {
	EventAt            int64
	Price              string
	Size               int64
	TradeType, Session string
	Direction          int32
}
type TradeBatch struct {
	Symbol     string
	Sequence   int64
	ReceivedAt int64
	Trades     []BatchTrade
}
type BatchHandoff struct {
	mu                             sync.Mutex
	h                              *Handoff
	epoch                          uint64
	symbol                         string
	highest                        int64
	digests                        map[int64][32]byte
	order                          []int64
	duplicates, accepted, excluded uint64
	revoked                        bool
}
type BatchHandoffStatus struct {
	HighestSequence                                   int64
	AcceptedBatches, DuplicateBatches, ExcludedTrades uint64
	RememberedBatches                                 int
	Revoked                                           bool
	Handoff                                           HandoffSnapshot
}

// Deliberately scoped to US regular-sale diagnostics. Special sales require
// a documented eligibility policy; do not silently treat them as ordinary.
func NewBatchHandoff(d storage.Dataset, c *calendar.Calendar, epoch uint64, cfg StreamConfig, ack time.Time, seedMinutes int) (*BatchHandoff, error) {
	h, e := NewHandoff(d, c, epoch, cfg, ack, seedMinutes)
	if e != nil {
		return nil, e
	}
	if !strings.HasSuffix(h.ref.Symbol, ".US") {
		return nil, hub.ErrUnsupported
	}
	return &BatchHandoff{h: h, epoch: epoch, symbol: h.ref.Symbol, digests: make(map[int64][32]byte)}, nil
}

func (b *BatchHandoff) fail(reason string, e error) error {
	b.revoked = true
	_ = b.h.MarkGap(b.epoch, reason)
	return e
}

// Apply uses a bounded replay ledger. Exact repeated packets keep the
// original receipt and contribute zero volume; equal-valued entries at
// distinct positions are not duplicates. Unknown older sequence and
// conflicting replay revoke the epoch. Sequence jumps do not prove loss.
func (b *BatchHandoff) Apply(epoch uint64, p TradeBatch, now time.Time) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if epoch != b.epoch {
		return ErrEpoch
	}
	if b.revoked {
		return ErrHandoff
	}
	s, e := hub.Normalize(p.Symbol)
	if e != nil || s != b.symbol || p.Sequence <= 0 || uint64(p.Sequence) > (math.MaxUint64-MaxBatchTrades)/MaxBatchTrades || p.ReceivedAt <= 0 || p.ReceivedAt > now.UnixMilli() || len(p.Trades) == 0 || len(p.Trades) > MaxBatchTrades {
		return b.fail("invalid_batch", hub.ErrInvalid)
	}
	// Validate bounds before encoding; receipt is intentionally not hashed.
	for _, t := range p.Trades {
		if t.EventAt <= 0 || t.EventAt > p.ReceivedAt || t.Size <= 0 || len(t.Price) > 80 || !pricePattern.MatchString(t.Price) || len(t.TradeType) > 16 || len(t.Session) > 16 {
			return b.fail("invalid_batch", hub.ErrInvalid)
		}
	}
	raw, e := json.Marshal(p.Trades)
	if e != nil {
		return b.fail("invalid_batch", e)
	}
	digest := sha256.Sum256(raw)
	if old, ok := b.digests[p.Sequence]; ok {
		if old != digest {
			return b.fail("batch_conflict", ErrTradeConflict)
		}
		// A duplicate still observes clock progression and revocation.
		// Never reapply its trades or adopt a replacement receipt.
		if e = b.h.applyBatch(epoch, nil, now); e != nil {
			return b.fail("batch_replay_revoked", e)
		}
		b.duplicates++
		return nil
	}
	if p.Sequence <= b.highest {
		return b.fail("batch_order", ErrBatchOrder)
	}
	trades := make([]Trade, 0, len(p.Trades))
	excluded := uint64(0)
	for i, t := range p.Trades {
		switch t.Session {
		case "pre", "post", "overnight":
			excluded++
			continue
		case "regular":
		default:
			return b.fail("unknown_session", ErrTradeEligibility)
		}
		if t.TradeType != "" {
			return b.fail("unverified_trade_type", ErrTradeEligibility)
		}
		seq := uint64(p.Sequence)*MaxBatchTrades + uint64(i+1)
		trades = append(trades, Trade{ID: strconv.FormatInt(p.Sequence, 10) + ":" + strconv.Itoa(i), Sequence: seq, EventAt: t.EventAt, ReceivedAt: p.ReceivedAt, Price: t.Price, Size: t.Size})
	}
	if e = b.h.applyBatch(epoch, trades, now); e != nil {
		return b.fail("batch_apply_failed", e)
	}
	b.highest = p.Sequence
	if len(b.order) == batchDigestLimit {
		delete(b.digests, b.order[0])
		copy(b.order, b.order[1:])
		b.order = b.order[:len(b.order)-1]
	}
	b.order = append(b.order, p.Sequence)
	b.digests[p.Sequence] = digest
	b.accepted++
	b.excluded += excluded
	return nil
}
func (b *BatchHandoff) LoadSeed(ctx context.Context, r ReferenceReader, epoch uint64, now time.Time) error {
	return b.h.LoadSeed(ctx, r, epoch, now)
}
func (b *BatchHandoff) MarkGap(epoch uint64, reason string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if epoch != b.epoch {
		return ErrEpoch
	}
	if e := b.h.MarkGap(epoch, reason); e != nil {
		return e
	}
	b.revoked = true
	return nil
}
func (b *BatchHandoff) Snapshot(now time.Time) BatchHandoffStatus {
	b.mu.Lock()
	defer b.mu.Unlock()
	v := b.h.Snapshot(now)
	return BatchHandoffStatus{HighestSequence: b.highest, AcceptedBatches: b.accepted, DuplicateBatches: b.duplicates, ExcludedTrades: b.excluded, RememberedBatches: len(b.order), Revoked: b.revoked || v.Revoked, Handoff: v}
}
