package marketcontract

import (
	"context"
	"errors"
	"strings"
	"time"
	_ "time/tzdata"

	"github.com/One-Piecs/longbridge-hub/v3/compat"
	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

var ErrCompatTruncated = errors.New("compat history truncated")
var ErrCompatUnrepresentable = errors.New("compat candle unrepresentable")
var ErrCompatRead = errors.New("compat history unavailable")

type CompatQuery struct {
	Symbol, Period, Start, End string
	Count                      int
}
type CompatMetadata struct {
	RequestedCount int    `json:"requestedCount"`
	ReturnedCount  int    `json:"returnedCount"`
	AtCap          bool   `json:"atCap"`
	Truncated      bool   `json:"truncated"`
	Verified       bool   `json:"verified"`
	VolumeUnit     string `json:"volumeUnit"`
}
type CompatHistory struct {
	Symbol           string             `json:"symbol"`
	Market           string             `json:"market"`
	Period           string             `json:"period"`
	Adjust           string             `json:"adjust"`
	Session          string             `json:"session"`
	Mode             string             `json:"mode"`
	Contract         string             `json:"contract"`
	Source           string             `json:"source"`
	Coalesced        bool               `json:"coalesced"`
	Dataset          storage.Dataset    `json:"dataset"`
	Interval         storage.Interval   `json:"interval"`
	Candles          []compat.Candle    `json:"candles"`
	CoverageComplete bool               `json:"coverage_complete"`
	UnverifiedRanges []storage.Interval `json:"unverified_ranges"`
	Metadata         CompatMetadata     `json:"metadata"`
}

// ReadCompatHistory projects the explicit date-only raw cache-v3 contract.
// Dates are inclusive exchange-local days. Never fills, converts volume,
// synthesizes candles or claims legacy provider verification.
func ReadCompatHistory(ctx context.Context, r historysync.AuditReader, id Identity, q CompatQuery) (CompatHistory, error) {
	var out CompatHistory
	if id.Source != "longbridge" || id.Basis != "date-v1" {
		return out, hub.ErrUnsupported
	}
	switch q.Period {
	case "1m", "5m", "15m", "30m", "1h", "1d":
	default:
		return out, hub.ErrUnsupported
	}
	symbol, err := hub.Normalize(q.Symbol)
	if err != nil {
		return out, err
	}
	market, zone := "CN", "Asia/Shanghai"
	if strings.HasSuffix(symbol, ".US") {
		market, zone = "US", "America/New_York"
	} else if strings.HasSuffix(symbol, ".HK") {
		market, zone = "HK", "Asia/Hong_Kong"
	}
	loc, err := time.LoadLocation(zone)
	if err != nil {
		return out, ErrCalendarUnavailable
	}
	start, e1 := time.ParseInLocation("2006-01-02", q.Start, loc)
	end, e2 := time.ParseInLocation("2006-01-02", q.End, loc)
	if e1 != nil || e2 != nil || end.Before(start) || end.Year() >= 9999 || q.Count < 1 || q.Count > 1000 {
		return out, hub.ErrInvalid
	}
	d, err := id.Dataset(symbol, q.Period, "regular", "none")
	if err != nil {
		return out, err
	}
	i, err := Range(start.UnixMilli(), end.AddDate(0, 0, 1).UnixMilli(), MaxSpanMS)
	if err != nil {
		return out, err
	}
	v, err := r.View(ctx, d, i, q.Count)
	if err != nil {
		return out, ErrCompatRead
	}
	if v.NextFrom != nil || len(v.Bars) > q.Count {
		return out, ErrCompatTruncated
	}
	missing, err := storage.MissingRanges(i, v.Coverage)
	if err != nil {
		return out, ErrCompatRead
	}
	candles := make([]compat.Candle, 0, len(v.Bars))
	var prev int64
	for _, o := range v.Bars {
		if o.Bar.OpenAt <= prev || o.Bar.OpenAt < i.Start || o.Bar.OpenAt >= i.End {
			return out, ErrCompatRead
		}
		b, err := compat.V2Candle(o)
		if err != nil {
			return out, ErrCompatUnrepresentable
		}
		candles = append(candles, b)
		prev = o.Bar.OpenAt
	}
	return CompatHistory{Symbol: symbol, Market: market, Period: d.Period, Adjust: "none", Session: "intraday", Mode: "date", Contract: "cache-v3", Source: "cache", Dataset: d, Interval: i, Candles: candles, CoverageComplete: len(missing) == 0, UnverifiedRanges: missing, Metadata: CompatMetadata{RequestedCount: q.Count, ReturnedCount: len(candles), AtCap: len(candles) == q.Count, VolumeUnit: "provider_raw"}}, nil
}
