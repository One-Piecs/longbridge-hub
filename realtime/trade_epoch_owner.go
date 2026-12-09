package realtime

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"math"
	"net/http"
	"sync"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/calendar"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

// TradeEpochOwner is a single, bounded diagnostic producer slot. Only the
// external producer may begin an epoch after an ACK; HTTP consumers cannot
// create subscriptions. It intentionally does not own a provider or retry.
// Never copy the owner after first use.
type TradeEpochOwner struct {
	mu     sync.Mutex
	next   uint64
	active *TradeEpoch
	closed bool
}

// TradeEpoch is an opaque capability. It is valid only for its issuing
// owner and exact active epoch. Old handlers stay bound to the revoked
// instance; they cannot accidentally follow a replacement.
type TradeEpoch struct {
	id             string
	epoch          uint64
	batch          *BatchHandoff
	ctx            context.Context
	cancel         context.CancelFunc
	revoked        chan struct{}
	handlersIssued bool // owner lock; one SSE admission slot per epoch
}

func (e *TradeEpoch) Identity() (string, uint64) { return e.id, e.epoch }

func (o *TradeEpochOwner) Begin(d storage.Dataset, c *calendar.Calendar, cfg StreamConfig, ack time.Time, seedMinutes int) (*TradeEpoch, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return nil, hub.ErrClosed
	}
	if o.active != nil {
		return nil, ErrStreamExists
	}
	if o.next == math.MaxUint64 {
		return nil, hub.ErrCapacity
	}
	n := o.next + 1
	b, e := NewBatchHandoff(d, c, n, cfg, ack, seedMinutes)
	if e != nil {
		return nil, e
	}
	var raw [16]byte
	if _, e = rand.Read(raw[:]); e != nil {
		return nil, e
	}
	ctx, cancel := context.WithCancel(context.Background())
	v := &TradeEpoch{id: hex.EncodeToString(raw[:]), epoch: n, batch: b, ctx: ctx, cancel: cancel, revoked: make(chan struct{})}
	o.next, o.active = n, v
	return v, nil
}
func (o *TradeEpochOwner) owns(e *TradeEpoch) bool { return e != nil && o.active == e && !o.closed }
func (o *TradeEpochOwner) Apply(e *TradeEpoch, p TradeBatch, now time.Time) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if !o.owns(e) {
		return ErrEpoch
	}
	if err := e.batch.Apply(e.epoch, p, now); err != nil {
		o.revokeLocked(e, "batch_failed")
		return err
	}
	return nil
}
func (o *TradeEpochOwner) LoadSeed(ctx context.Context, e *TradeEpoch, r ReferenceReader, now time.Time) error {
	o.mu.Lock()
	if !o.owns(e) {
		o.mu.Unlock()
		return ErrEpoch
	}
	// Cancellation is propagated without holding the owner lock during
	// IO. Handoff itself checks sticky revocation before seed adoption.
	readCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(e.ctx, cancel)
	o.mu.Unlock()
	defer cancel()
	defer stop()
	err := e.batch.LoadSeed(readCtx, r, e.epoch, now)
	o.mu.Lock()
	defer o.mu.Unlock()
	if !o.owns(e) {
		return ErrEpoch
	}
	if err != nil {
		o.revokeLocked(e, "seed_failed")
		return err
	}
	return nil
}
func (o *TradeEpochOwner) revokeLocked(e *TradeEpoch, reason string) {
	_ = e.batch.MarkGap(e.epoch, reason)
	o.active = nil
	e.cancel()
	close(e.revoked)
}

// Disconnect is idempotent for stale callers: it returns ErrEpoch without
// touching the active replacement. Only bounded fixed reasons enter wire state.
func (o *TradeEpochOwner) Disconnect(e *TradeEpoch) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if !o.owns(e) {
		return ErrEpoch
	}
	o.revokeLocked(e, "disconnect")
	return nil
}
func (o *TradeEpochOwner) Close() {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.active != nil {
		o.revokeLocked(o.active, "owner_closed")
	}
	o.closed = true
}
func (o *TradeEpochOwner) Handlers(e *TradeEpoch, token string, clock func() time.Time) (http.Handler, http.Handler, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if !o.owns(e) {
		return nil, nil, ErrEpoch
	}
	if e.handlersIssued {
		return nil, nil, ErrStreamExists
	}
	h, err := NewProvisionalHandler(e.batch, e.id, token, clock)
	if err != nil {
		return nil, nil, err
	}
	s, err := newOwnedProvisionalSSEHandler(e.batch, e.id, token, clock, time.Second, provisionalSSELifetime, provisionalSSEFrames, e.revoked)
	if err != nil {
		return nil, nil, err
	}
	e.handlersIssued = true
	return h, s, nil
}
