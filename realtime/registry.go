package realtime

import (
	"errors"
	"math"
	"sync"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/calendar"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

var (
	ErrStreamExists  = errors.New("dataset stream already registered")
	ErrStreamMissing = errors.New("stream registration not found")
)

// RegistryConfig is an owner-selected local capacity, not a provider entitlement.
// MaxTrades is the sum of reserved per-stream limits, not a dynamic soft cap.
type RegistryConfig struct{ MaxStreams, MaxTrades int }

// Registration is valid only in the Registry that issued it. IDs are not reused
// during that registry's lifetime, even if a dataset is removed and re-added.
type Registration uint64

type registryEntry struct {
	key    string
	stream *Stream
}

type RegistryStats struct {
	Streams        int `json:"streams"`
	MaxStreams     int `json:"max_streams"`
	ReservedTrades int `json:"reserved_trades"`
	RetainedTrades int `json:"retained_trades"`
	MaxTrades      int `json:"max_trades"`
}

// Registry owns every registered Stream; raw pointers never escape. Operations
// serialize with removal so stale callbacks cannot mutate a replacement stream.
// No subscription, goroutine, storage or provider call is implicit.
type Registry struct {
	mu       sync.Mutex
	cfg      RegistryConfig
	next     Registration
	reserved int
	entries  map[Registration]registryEntry
	keys     map[string]Registration
}

func NewRegistry(cfg RegistryConfig) (*Registry, error) {
	if cfg.MaxStreams < 1 || cfg.MaxStreams > 1024 || cfg.MaxTrades < 1 || cfg.MaxTrades > 1000000 {
		return nil, hub.ErrInvalid
	}
	return &Registry{cfg: cfg, entries: make(map[Registration]registryEntry), keys: make(map[string]Registration)}, nil
}

func (r *Registry) Register(d storage.Dataset, c *calendar.Calendar, epoch uint64, cfg StreamConfig) (Registration, error) {
	key, err := d.Key()
	if err != nil {
		return 0, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.keys[key]; ok {
		return 0, ErrStreamExists
	}
	s, err := NewStream(d, c, epoch, cfg)
	if err != nil {
		return 0, err
	}
	if len(r.entries) >= r.cfg.MaxStreams || cfg.MaxTrades > r.cfg.MaxTrades-r.reserved || uint64(r.next) == math.MaxUint64 {
		return 0, hub.ErrCapacity
	}
	r.next++
	r.entries[r.next] = registryEntry{key, s}
	r.keys[key] = r.next
	r.reserved += cfg.MaxTrades
	return r.next, nil
}

// Remove returns the final provisional snapshot, including any sticky repair
// state. The caller owns its disposition; no implicit durable repair is claimed.
func (r *Registry) Remove(id Registration) (StreamSnapshot, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.entries[id]
	if !ok {
		return StreamSnapshot{}, ErrStreamMissing
	}
	v := e.stream.Snapshot()
	delete(r.entries, id)
	delete(r.keys, e.key)
	r.reserved -= e.stream.cfg.MaxTrades
	return v, nil
}
func (r *Registry) Apply(id Registration, epoch uint64, t Trade, asOf time.Time) (*MinuteUpdate, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.entries[id]
	if !ok {
		return nil, ErrStreamMissing
	}
	return e.stream.Apply(epoch, t, asOf)
}
func (r *Registry) Advance(id Registration, asOf time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.entries[id]
	if !ok {
		return ErrStreamMissing
	}
	return e.stream.Advance(asOf)
}
func (r *Registry) MarkGap(id Registration, epoch uint64, reason string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.entries[id]
	if !ok {
		return ErrStreamMissing
	}
	return e.stream.MarkGap(epoch, reason)
}
func (r *Registry) ResetEpoch(id Registration, epoch uint64, asOf time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.entries[id]
	if !ok {
		return ErrStreamMissing
	}
	return e.stream.ResetEpoch(epoch, asOf)
}
func (r *Registry) Snapshot(id Registration) (StreamSnapshot, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.entries[id]
	if !ok {
		return StreamSnapshot{}, ErrStreamMissing
	}
	return e.stream.Snapshot(), nil
}
func (r *Registry) Stats() RegistryStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	v := RegistryStats{Streams: len(r.entries), MaxStreams: r.cfg.MaxStreams, ReservedTrades: r.reserved, MaxTrades: r.cfg.MaxTrades}
	// Registry exclusively owns these streams; no operation can run concurrently.
	for _, e := range r.entries {
		v.RetainedTrades += len(e.stream.ids)
	}
	return v
}
