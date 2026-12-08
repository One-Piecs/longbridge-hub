// Package realtime implements causal, provisional bar aggregation. It does not
// subscribe to a provider or declare a bar authoritative.
package realtime

import (
	"errors"
	"math"
	"math/big"
	"regexp"
	"strings"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/calendar"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

const MaxMinuteTrades = 10000

var (
	ErrTradeConflict = errors.New("conflicting trade identity or ordering")
	ErrTradeBudget   = errors.New("minute trade budget exceeded")
	pricePattern     = regexp.MustCompile(`^[0-9]+(\.[0-9]+)?$`)
)

// Trade is a normalized executed trade, not a quote or a cumulative volume.
// Adapter must establish eligibility and stable sequence within one epoch.
// Sequence must uniquely order trades with the same event timestamp.
type Trade struct {
	ID                  string
	Sequence            uint64
	EventAt, ReceivedAt int64
	Price               string
	Size                int64
}

// MinuteInput binds one batch to one canonical dataset and connection epoch.
// Caller must not combine epochs, providers, scopes or incompatible sessions.
type MinuteInput struct {
	Dataset storage.Dataset
	Epoch   uint64
	OpenAt  int64
	Trades  []Trade
}

func minuteBasis(c *calendar.Calendar) string { return "trade-minute-v1:" + c.Version() }

// MinuteBasis keeps trade-derived provisional bars separate from fetched bars.
func MinuteBasis(c *calendar.Calendar) (string, error) {
	if c == nil || len(minuteBasis(c)) > 128 {
		return "", hub.ErrInvalid
	}
	return minuteBasis(c), nil
}

// AggregateMinute accepts a bounded batch of eligible executed trades for a
// single regular minute. It uses only observations received by asOf; any future
// or invalid trade fails the batch. An empty minute produces no observation.
// The result is provisional: confirmation stays nil, close_at is the declared
// derived bucket boundary, and receipt is the latest contributing trade receipt.
// This is not a completeness claim, nor a guarantee of point-in-time storage.
func AggregateMinute(in MinuteInput, c *calendar.Calendar, asOf time.Time) (*storage.Observation, error) {
	if _, err := in.Dataset.Key(); err != nil {
		return nil, err
	}
	basis, err := MinuteBasis(c)
	if err != nil {
		return nil, err
	}
	d := in.Dataset
	if d.Period != "1m" || d.Session != "regular" || d.Adjustment != "none" || d.Basis != basis {
		return nil, hub.ErrUnsupported
	}
	symbol, _ := hub.Normalize(d.Symbol)
	market := calendar.CN
	if strings.HasSuffix(symbol, ".US") {
		market = calendar.US
	} else if strings.HasSuffix(symbol, ".HK") {
		market = calendar.HK
	}
	if market != c.Market() || in.Epoch == 0 || in.OpenAt <= 0 || in.OpenAt > math.MaxInt64-60000 || in.OpenAt > asOf.UnixMilli() || in.OpenAt%60000 != 0 {
		return nil, hub.ErrInvalid
	}
	if len(in.Trades) > MaxMinuteTrades {
		return nil, ErrTradeBudget
	}
	start := time.UnixMilli(in.OpenAt)
	end := in.OpenAt + 60000
	day := c.RegularDayAt(start)
	if day.State != calendar.Open {
		return nil, hub.ErrUnsupported
	}
	inside := false
	for _, w := range day.Windows {
		if !start.Before(w.Start) && !time.UnixMilli(end).After(w.End) {
			inside = true
			break
		}
	}
	if !inside {
		return nil, hub.ErrUnsupported
	}
	if len(in.Trades) == 0 {
		return nil, nil
	}
	seen := make(map[string]Trade, len(in.Trades))
	seq := make(map[uint64]string, len(in.Trades))
	var first, last Trade
	var high, low *big.Rat
	var highText, lowText string
	var volume, received int64
	earlier := func(a, b Trade) bool {
		return a.EventAt < b.EventAt || (a.EventAt == b.EventAt && a.Sequence < b.Sequence)
	}
	for _, t := range in.Trades {
		if t.ID == "" || len(t.ID) > 128 || t.Sequence == 0 || t.EventAt < in.OpenAt || t.EventAt >= end || t.ReceivedAt < t.EventAt || t.ReceivedAt > asOf.UnixMilli() || t.Size <= 0 || len(t.Price) > 80 || !pricePattern.MatchString(t.Price) {
			return nil, hub.ErrInvalid
		}
		if old, ok := seen[t.ID]; ok {
			// Repeated delivery may carry a later receipt; all economic fields and
			// ordering must agree. Keep the earliest known receipt for this trade.
			oldReceipt := old.ReceivedAt
			old.ReceivedAt = t.ReceivedAt
			if old != t {
				return nil, ErrTradeConflict
			}
			if t.ReceivedAt < oldReceipt {
				seen[t.ID] = t
			}
			continue
		}
		if _, ok := seq[t.Sequence]; ok {
			return nil, ErrTradeConflict
		}
		p, ok := new(big.Rat).SetString(t.Price)
		if !ok || p.Sign() <= 0 {
			return nil, hub.ErrInvalid
		}
		if volume > math.MaxInt64-t.Size {
			return nil, hub.ErrInvalid
		}
		if len(seen) == 0 || earlier(t, first) {
			first = t
		}
		if len(seen) == 0 || earlier(last, t) {
			last = t
		}
		if high == nil || p.Cmp(high) > 0 {
			high, highText = p, t.Price
		}
		if low == nil || p.Cmp(low) < 0 {
			low, lowText = p, t.Price
		}
		// For equal numeric prices, choose a deterministic representation independent
		// of arrival order. Open/close preserve the corresponding trade price.
		if p.Cmp(high) == 0 && t.Price < highText {
			highText = t.Price
		}
		if p.Cmp(low) == 0 && t.Price < lowText {
			lowText = t.Price
		}
		seen[t.ID] = t
		seq[t.Sequence] = t.ID
		volume += t.Size
	}
	for _, t := range seen {
		received = max(received, t.ReceivedAt)
	}
	o := storage.Observation{Bar: hub.Bar{OpenAt: in.OpenAt, CloseAt: &end, Open: first.Price, High: highText, Low: lowText, Close: last.Price, Volume: volume}, ReceivedAt: received}
	if err = o.Validate(); err != nil {
		return nil, err
	}
	return &o, nil
}
