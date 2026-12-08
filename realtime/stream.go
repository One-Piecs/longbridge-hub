package realtime

import (
	"errors"
	"math"
	"math/big"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/calendar"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

var (
	ErrEpoch     = errors.New("trade stream epoch mismatch")
	ErrClock     = errors.New("trade stream clock moved backwards")
	ErrLateTrade = errors.New("trade is outside retained minute window")
)

// StreamConfig bounds one caller-owned dataset stream. RetainMinutes includes
// the current wall-clock minute. MaxTrades limits unique retained trades.
type StreamConfig struct{ RetainMinutes, MaxTrades int }

// MinuteUpdate is an in-memory version, never a durable commit or authoritative
// confirmation. KnownAt is adoption time, distinct from contributing receipts.
type MinuteUpdate struct {
	Epoch         uint64              `json:"epoch"`
	Observation   storage.Observation `json:"observation"`
	LocalRevision uint64              `json:"local_revision"`
	KnownAt       int64               `json:"known_at"`
	Late          bool                `json:"late"`
}

type StreamSnapshot struct {
	Dataset          storage.Dataset `json:"dataset"`
	Epoch            uint64          `json:"epoch"`
	AsOf             int64           `json:"as_of"`
	RetainedFrom     int64           `json:"retained_from"`
	Minutes          []MinuteUpdate  `json:"minutes"`
	Trades           int             `json:"trades"`
	RepairRequired   bool            `json:"repair_required"`
	GapCount         uint64          `json:"gap_count"`
	LastGap          string          `json:"last_gap,omitempty"`
	DiscardedMinutes uint64          `json:"discarded_minutes"`
}

type minuteState struct {
	trades      []Trade
	update      MinuteUpdate
	first, last Trade
}

// Stream owns bounded provisional state for a single dataset and epoch. It
// infers neither sequence continuity nor no-trade minutes. Callers must report
// upstream gaps explicitly, and retain authoritative repair work separately.
type Stream struct {
	mu                  sync.Mutex
	dataset             storage.Dataset
	calendar            *calendar.Calendar
	cfg                 StreamConfig
	epoch               uint64
	asOf                int64
	minutes             map[int64]*minuteState
	ids                 map[string]Trade
	sequences           map[uint64]string
	gapCount, discarded uint64
	lastGap             string
}

func NewStream(d storage.Dataset, c *calendar.Calendar, epoch uint64, cfg StreamConfig) (*Stream, error) {
	if _, err := d.Key(); err != nil {
		return nil, err
	}
	basis, err := MinuteBasis(c)
	if err != nil {
		return nil, err
	}
	if epoch == 0 || cfg.RetainMinutes < 1 || cfg.RetainMinutes > 120 || cfg.MaxTrades < 1 || cfg.MaxTrades > 100000 {
		return nil, hub.ErrInvalid
	}
	d.Symbol, _ = hub.Normalize(d.Symbol)
	market := calendar.CN
	if strings.HasSuffix(d.Symbol, ".US") {
		market = calendar.US
	} else if strings.HasSuffix(d.Symbol, ".HK") {
		market = calendar.HK
	}
	if market != c.Market() {
		return nil, hub.ErrInvalid
	}
	if d.Period != "1m" || d.Session != "regular" || d.Adjustment != "none" || d.Basis != basis {
		return nil, hub.ErrUnsupported
	}
	return &Stream{dataset: d, calendar: c, cfg: cfg, epoch: epoch, minutes: make(map[int64]*minuteState), ids: make(map[string]Trade), sequences: make(map[uint64]string)}, nil
}
func (s *Stream) retainedFrom() int64 {
	return max(0, s.asOf/60000*60000-int64(s.cfg.RetainMinutes-1)*60000)
}
func (s *Stream) advance(asOf time.Time) error {
	ms := asOf.UnixMilli()
	if ms <= 0 {
		return hub.ErrInvalid
	}
	if ms < s.asOf {
		return ErrClock
	}
	s.asOf = ms
	for at, m := range s.minutes {
		if at >= s.retainedFrom() {
			continue
		}
		for _, t := range m.trades {
			delete(s.ids, t.ID)
			delete(s.sequences, t.Sequence)
		}
		delete(s.minutes, at)
		s.discarded++
	}
	return nil
}
func (s *Stream) Advance(asOf time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.advance(asOf)
}
func (s *Stream) noteGap(reason string) { s.gapCount++; s.lastGap = reason }

// MarkGap records a caller-observed discontinuity without fabricating a range.
// Sequence jumps alone are not evidence of a gap. RepairRequired is sticky.
func (s *Stream) MarkGap(epoch uint64, reason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if epoch != s.epoch {
		return ErrEpoch
	}
	if reason == "" || len(reason) > 128 {
		return hub.ErrInvalid
	}
	s.noteGap(reason)
	return nil
}

// ResetEpoch discards old provisional state, even if minute labels overlap.
// A transition always requires reconciliation; no implicit carry-forward occurs.
func (s *Stream) ResetEpoch(epoch uint64, asOf time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if epoch <= s.epoch {
		return ErrEpoch
	}
	if err := s.advance(asOf); err != nil {
		return err
	}
	s.discarded += uint64(len(s.minutes))
	clear(s.minutes)
	clear(s.ids)
	clear(s.sequences)
	s.epoch = epoch
	s.noteGap("epoch_changed")
	return nil
}

func cloneUpdate(u MinuteUpdate) MinuteUpdate {
	if p := u.Observation.Bar.CloseAt; p != nil {
		v := *p
		u.Observation.Bar.CloseAt = &v
	}
	if p := u.Observation.Bar.Confirmed; p != nil {
		v := *p
		u.Observation.Bar.Confirmed = &v
	}
	return u
}

// Apply adopts a single normalized eligible trade at asOf. Returns nil for a
// duplicate. A rejected same-epoch trade records repair-required (except clock
// errors). The clock may prune old buckets even if the trade is rejected.
// Retained IDs/sequences are deduplicated; identity beyond retention is not known.
// The first accepted receipt of an identical trade is retained. A late accepted
// trade creates a new local revision, never a confirmed bar or durable event.
func (s *Stream) Apply(epoch uint64, t Trade, asOf time.Time) (*MinuteUpdate, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if epoch != s.epoch {
		return nil, ErrEpoch
	}
	if err := s.advance(asOf); err != nil {
		return nil, err
	}
	at := t.EventAt / 60000 * 60000
	in := MinuteInput{Dataset: s.dataset, Epoch: epoch, OpenAt: at, Trades: []Trade{t}}
	o, err := AggregateMinute(in, s.calendar, asOf)
	if err != nil {
		s.noteGap("invalid_trade")
		return nil, err
	}
	if at < s.retainedFrom() {
		s.noteGap("late_trade")
		return nil, ErrLateTrade
	}
	if old, ok := s.ids[t.ID]; ok {
		old.ReceivedAt = t.ReceivedAt
		if old != t {
			s.noteGap("trade_conflict")
			return nil, ErrTradeConflict
		}
		return nil, nil
	}
	if _, ok := s.sequences[t.Sequence]; ok {
		s.noteGap("trade_conflict")
		return nil, ErrTradeConflict
	}
	m := s.minutes[at]
	if len(s.ids) >= s.cfg.MaxTrades || (m != nil && len(m.trades) >= MaxMinuteTrades) {
		s.noteGap("trade_budget")
		return nil, ErrTradeBudget
	}
	// AggregateMinute validates the single trade. Extend the previous summary
	// without rescanning retained trades; no mutation until overflow is checked.
	revision := uint64(1)
	first, last := t, t
	if m != nil {
		old := m.update.Observation
		if old.Bar.Volume > math.MaxInt64-t.Size {
			s.noteGap("aggregation_failed")
			return nil, hub.ErrInvalid
		}
		revision = m.update.LocalRevision + 1
		first, last = m.first, m.last
		if tradeEarlier(t, first) {
			first = t
		}
		if tradeEarlier(last, t) {
			last = t
		}
		o.Bar.Open, o.Bar.Close = first.Price, last.Price
		o.Bar.High = chooseExtreme(old.Bar.High, t.Price, true)
		o.Bar.Low = chooseExtreme(old.Bar.Low, t.Price, false)
		o.Bar.Volume += old.Bar.Volume
		o.ReceivedAt = max(old.ReceivedAt, t.ReceivedAt)
	}
	u := MinuteUpdate{Epoch: epoch, Observation: *o, LocalRevision: revision, KnownAt: s.asOf, Late: s.asOf >= at+60000}
	if m == nil {
		m = &minuteState{}
		s.minutes[at] = m
	}
	m.trades = append(m.trades, t)
	m.update, m.first, m.last = u, first, last
	s.ids[t.ID] = t
	s.sequences[t.Sequence] = t.ID
	out := cloneUpdate(u)
	return &out, nil
}

// Snapshot is a current in-memory view, not a historical as-of read. Eviction
// is not proof of absence, and retained bars may be incomplete even without gaps.
func (s *Stream) Snapshot() StreamSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := StreamSnapshot{Dataset: s.dataset, Epoch: s.epoch, AsOf: s.asOf, RetainedFrom: s.retainedFrom(), Minutes: make([]MinuteUpdate, 0, len(s.minutes)), Trades: len(s.ids), RepairRequired: s.gapCount > 0, GapCount: s.gapCount, LastGap: s.lastGap, DiscardedMinutes: s.discarded}
	for _, m := range s.minutes {
		v.Minutes = append(v.Minutes, cloneUpdate(m.update))
	}
	sort.Slice(v.Minutes, func(i, j int) bool { return v.Minutes[i].Observation.Bar.OpenAt < v.Minutes[j].Observation.Bar.OpenAt })
	return v
}

// Inputs were validated before reaching the accumulator. Equal numeric extrema
// keep the same deterministic text tie-break as the batch implementation.
func chooseExtreme(old, incoming string, high bool) string {
	a, _ := new(big.Rat).SetString(old)
	b, _ := new(big.Rat).SetString(incoming)
	cmp := b.Cmp(a)
	if (high && cmp > 0) || (!high && cmp < 0) || (cmp == 0 && incoming < old) {
		return incoming
	}
	return old
}
func tradeEarlier(a, b Trade) bool {
	return a.EventAt < b.EventAt || (a.EventAt == b.EventAt && a.Sequence < b.Sequence)
}
