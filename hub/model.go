package hub

import (
	"context"
	"errors"
	"regexp"
	"strings"
)

var (
	ErrInvalid               = errors.New("invalid request")
	ErrCapacity              = errors.New("subscription capacity exceeded")
	ErrClosed                = errors.New("hub closed")
	ErrUnsupported           = errors.New("unsupported capability")
	ErrQuotePermissionDenied = errors.New("quote permission denied")
	ErrQuoteSymbolNotFound   = errors.New("quote symbol not found")
	us                       = regexp.MustCompile(`^[A-Z0-9][A-Z0-9.\-]{0,19}$`)
	digits                   = regexp.MustCompile(`^[0-9]+$`)
)

// Prices are decimal strings; empty means missing, never a fabricated zero.
// All timestamps on the wire are Unix milliseconds.
type Quote struct {
	Symbol         string             `json:"symbol"`
	Last           string             `json:"last"`
	PrevClose      string             `json:"prev_close,omitempty"`
	EventAt        int64              `json:"event_at"`
	ReceivedAt     int64              `json:"received_at"`
	Session        string             `json:"session"`
	Quality        string             `json:"quality"` // unknown, delayed, realtime, demo
	Source         string             `json:"source"`
	SourceSequence int64              `json:"source_sequence,omitempty"`
	Candle         DesktopQuoteFields `json:"-"` // volatile, never part of the HTTP/SSE contract
}
type Bar struct {
	OpenAt    int64  `json:"open_at"`
	CloseAt   *int64 `json:"close_at"` // nil until calendar semantics verified
	Open      string `json:"open"`
	High      string `json:"high"`
	Low       string `json:"low"`
	Close     string `json:"close"`
	Volume    int64  `json:"volume"`
	Confirmed *bool  `json:"confirmed"` // nil means unknown
}
type Query struct {
	Symbol, Period, Adjustment, Session string
	Count                               int
}
type Series struct {
	Symbol     string `json:"symbol"`
	Period     string `json:"period"`
	Adjustment string `json:"adjustment"`
	Session    string `json:"session"`
	Source     string `json:"source"`
	Quality    string `json:"quality"`
	Bars       []Bar  `json:"bars"`
}
type Event struct {
	Type     string `json:"type"`
	Sequence uint64 `json:"sequence"`
	Quote    Quote  `json:"quote"`
}

// Provider owns exactly one upstream quote context. Subscribe/Unsubscribe are
// serialized by Hub. Implementations must document ambiguous RPC failures.
type Provider interface {
	Quotes(context.Context, []string) ([]Quote, error)
	History(context.Context, Query) (Series, error)
	Subscribe(context.Context, string) error
	Unsubscribe(context.Context, string) error
	Close() error
}

func Normalize(s string) (string, error) {
	s = strings.ToUpper(strings.TrimSpace(s))
	var suffix, code string
	if p := strings.SplitN(s, ":", 2); len(p) == 2 {
		code = p[1]
		switch p[0] {
		case "US":
			suffix = "US"
		case "HKEX":
			suffix = "HK"
		case "SSE":
			suffix = "SH"
		case "SZSE":
			suffix = "SZ"
		}
	} else if i := strings.LastIndex(s, "."); i > 0 {
		code, suffix = s[:i], s[i+1:]
	}
	switch suffix {
	case "US":
		if !us.MatchString(code) {
			return "", ErrInvalid
		}
	case "HK":
		if len(code) > 5 || !digits.MatchString(code) {
			return "", ErrInvalid
		}
		code = strings.TrimLeft(code, "0")
		if code == "" {
			return "", ErrInvalid
		}
	case "SH", "SZ":
		if len(code) != 6 || !digits.MatchString(code) {
			return "", ErrInvalid
		}
	default:
		return "", ErrInvalid
	}
	return code + "." + suffix, nil
}
func Validate(q Query) (Query, error) {
	var err error
	q.Symbol, err = Normalize(q.Symbol)
	if err != nil {
		return q, err
	}
	switch q.Period {
	case "1m", "5m", "15m", "30m", "1h", "1d", "1w", "1M":
	default:
		return q, ErrInvalid
	}
	switch q.Adjustment {
	case "none", "forward":
	default:
		return q, ErrInvalid
	}
	switch q.Session {
	case "regular", "all":
	default:
		return q, ErrInvalid
	}
	if q.Count < 1 || q.Count > 1000 {
		return q, ErrInvalid
	}
	return q, nil
}
