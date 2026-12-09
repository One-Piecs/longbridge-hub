package realtime

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/calendar"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

var ErrProducerPending = errors.New("trade subscription not acknowledged")

// TradeProducer is a bounded, offline lifecycle adapter. The caller must
// attach each callback to its original attempt, and attest the explicit ACK.
// An SDK reconnect notification alone is not an ACK or proof of continuity.
// No provider calls, timers, automatic reconnect, or route registration.
type TradeProducer struct {
	mu                                 sync.Mutex
	owner                              TradeEpochOwner
	d                                  storage.Dataset
	c                                  *calendar.Calendar
	cfg                                StreamConfig
	seedMinutes, maxAttempts, attempts int
	current                            *ProducerAttempt
	closed                             bool
	routeIssued                        bool // one stable diagnostic router per producer
}

// ProducerAttempt is an opaque lease, issued before subscription.
// Its mutable fields are protected by the issuing producer's lock.
type ProducerAttempt struct {
	started time.Time
	ack     time.Time
	epoch   *TradeEpoch
}

func NewTradeProducer(d storage.Dataset, c *calendar.Calendar, cfg StreamConfig, seedMinutes, maxAttempts int) (*TradeProducer, error) {
	if seedMinutes < 1 || seedMinutes > 120 || maxAttempts < 1 || maxAttempts > 32 || d.Source != "longbridge" {
		return nil, hub.ErrInvalid
	}
	s, e := NewStream(d, c, 1, cfg)
	if e != nil {
		return nil, e
	}
	if !strings.HasSuffix(s.dataset.Symbol, ".US") {
		return nil, hub.ErrUnsupported
	}
	return &TradeProducer{d: s.dataset, c: c, cfg: cfg, seedMinutes: seedMinutes, maxAttempts: maxAttempts}, nil
}
func (p *TradeProducer) Start(now time.Time) (*ProducerAttempt, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, hub.ErrClosed
	}
	if p.current != nil {
		return nil, ErrStreamExists
	}
	if p.attempts >= p.maxAttempts {
		return nil, hub.ErrCapacity
	}
	if now.UnixMilli() <= 0 {
		return nil, hub.ErrInvalid
	}
	a := &ProducerAttempt{started: now}
	p.attempts++
	p.current = a
	return a, nil
}
func (p *TradeProducer) owns(a *ProducerAttempt) bool { return a != nil && a == p.current && !p.closed }
func (p *TradeProducer) Acknowledge(a *ProducerAttempt, now time.Time) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.owns(a) {
		return ErrEpoch
	}
	if a.epoch != nil {
		return ErrStreamExists
	}
	if now.Before(a.started) {
		p.current = nil
		return ErrClock
	}
	e, err := p.owner.Begin(p.d, p.c, p.cfg, now, p.seedMinutes)
	if err != nil {
		p.current = nil
		return err
	}
	a.ack, a.epoch = now, e
	return nil
}
func (p *TradeProducer) admitted(a *ProducerAttempt) (*TradeEpoch, error) {
	if !p.owns(a) {
		return nil, ErrEpoch
	}
	if a.epoch == nil {
		return nil, ErrProducerPending
	}
	return a.epoch, nil
}

// Ingest validates the lease and ACK before invoking the conversion callback.
// Conversion is local and synchronous, never IO. A callback timestamped
// before the ACK is ignored even if delivered to this method after ACK.
// Any malformed post-ACK conversion or batch revokes the producer.
func (p *TradeProducer) Ingest(a *ProducerAttempt, received, now time.Time, convert func() (TradeBatch, error)) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	e, err := p.admitted(a)
	if err != nil {
		return err
	}
	if received.Before(a.ack) {
		return ErrProducerPending
	}
	if convert == nil || received.After(now) {
		_ = p.owner.Disconnect(e)
		p.current = nil
		return hub.ErrInvalid
	}
	b, err := convert()
	if err != nil || b.ReceivedAt != received.UnixMilli() {
		_ = p.owner.Disconnect(e)
		p.current = nil
		if err != nil {
			return err
		}
		return hub.ErrInvalid
	}
	if err = p.owner.Apply(e, b, now); err != nil {
		p.current = nil
		return err
	}
	return nil
}
func (p *TradeProducer) LoadSeed(ctx context.Context, a *ProducerAttempt, r ReferenceReader, now time.Time) error {
	p.mu.Lock()
	e, err := p.admitted(a)
	p.mu.Unlock()
	if err != nil {
		return err
	}
	err = p.owner.LoadSeed(ctx, e, r, now)
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.owns(a) {
		return ErrEpoch
	}
	if err != nil {
		p.current = nil
	}
	return err
}
func (p *TradeProducer) Handlers(a *ProducerAttempt, token string, clock func() time.Time) (http.Handler, http.Handler, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.routeIssued {
		return nil, nil, ErrStreamExists
	}
	e, err := p.admitted(a)
	if err != nil {
		return nil, nil, err
	}
	return p.owner.Handlers(e, token, clock)
}

// End is used for failed subscribe, disconnect, or a reconnect notification.
// The next attempt must receive a separate explicit ACK, with a new lease.
func (p *TradeProducer) End(a *ProducerAttempt) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.owns(a) {
		return ErrEpoch
	}
	var err error
	if a.epoch != nil {
		err = p.owner.Disconnect(a.epoch)
	}
	p.current = nil
	return err
}
func (p *TradeProducer) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	p.current = nil
	p.owner.Close()
}
