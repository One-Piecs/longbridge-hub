package hub

import (
	"fmt"
	"strings"
)

// The vendor offset cursor is addressed by a calendar date plus HH:mm text.
//
// A real authorized probe on 2026-12-05 (docs/remediation/docs/upstream-probe-2026-12-05.md)
// established two dimensions: the naive datetime is interpreted in market local
// time with DST applied, and the anchor minute is inclusive. Those values are
// only declared when the operator explicitly opts in; the default stays
// UNKNOWN so no collector is told a semantic the deployment did not verify.
const (
	// HistoryCursorProbeDate is when the cursor semantics were established
	// against the live vendor.
	HistoryCursorProbeDate = "2026-12-05"

	// HistoryContractDeclaredUnverified is the default declaration.
	HistoryContractDeclaredUnverified = "unverified"

	// HistoryContractDeclaredProbed is the opt-in declaration backed by the probe.
	HistoryContractDeclaredProbed = "probed-" + HistoryCursorProbeDate

	// HistoryContractVersion is kept as the name of the unverified version so
	// existing clients and tests keep referring to the same string.
	HistoryContractVersion = "r0-unverified"

	// HistoryCursorTimezoneUnknown marks unverified cursor timezone semantics.
	HistoryCursorTimezoneUnknown = "UNKNOWN"

	// HistoryCursorBoundaryUnknown marks unverified boundary inclusivity.
	HistoryCursorBoundaryUnknown = "UNKNOWN"

	// HistoryCursorTimezoneMarketLocal is the probed timezone semantic: the
	// cursor text is market local time and follows DST.
	HistoryCursorTimezoneMarketLocal = "market-local"

	// HistoryCursorBoundaryInclusive is the probed boundary semantic: the anchor
	// minute itself is part of the returned page.
	HistoryCursorBoundaryInclusive = "inclusive"
)

// NormalizeHistoryContractDeclaration validates the operator-declared cursor
// contract. An unknown value is rejected instead of silently falling back.
func NormalizeHistoryContractDeclaration(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", HistoryContractDeclaredUnverified:
		return HistoryContractDeclaredUnverified, nil
	case HistoryContractDeclaredProbed:
		return HistoryContractDeclaredProbed, nil
	default:
		return "", fmt.Errorf("invalid history cursor contract %q (use %q or %q)", raw, HistoryContractDeclaredUnverified, HistoryContractDeclaredProbed)
	}
}

// HistoryCursorContractFor builds the contract to report for one request under
// the declared contract mode.
func HistoryCursorContractFor(declared, datetime string) HistoryCursorContract {
	contract := HistoryCursorContract{
		Timezone:       HistoryCursorTimezoneUnknown,
		Boundary:       HistoryCursorBoundaryUnknown,
		Version:        HistoryContractVersion,
		Input:          datetime,
		SecondsDropped: historyCursorDropsSeconds(datetime),
	}
	if declared == HistoryContractDeclaredProbed {
		contract.Timezone = HistoryCursorTimezoneMarketLocal
		contract.Boundary = HistoryCursorBoundaryInclusive
		contract.Version = HistoryContractDeclaredProbed
		contract.Evidence = "probe-" + HistoryCursorProbeDate
	}
	return contract
}

// Verified reports whether the contract may gate strict history mode: only a
// probed declaration with no UNKNOWN dimension qualifies.
func (c HistoryCursorContract) Verified() bool {
	return c.Timezone != HistoryCursorTimezoneUnknown &&
		c.Boundary != HistoryCursorBoundaryUnknown &&
		strings.HasPrefix(c.Version, "probed-")
}

// HistoryCursorContract describes what is actually known about one history
// cursor request. Fields are additive so legacy clients keep their shape.
type HistoryCursorContract struct {
	Timezone string `json:"timezone"`
	Boundary string `json:"boundary"`
	Version  string `json:"version"`
	// Input is the caller-supplied cursor echoed back verbatim.
	Input string `json:"input,omitempty"`
	// SecondsDropped reports that the caller supplied a second-precision cursor
	// the vendor cannot address; the hub does not pretend the second survived.
	SecondsDropped bool `json:"secondsDropped,omitempty"`
	// Evidence names the probe record the declared values rest on.
	Evidence string `json:"evidence,omitempty"`
}

// HistoryPageConstraints declares the parameter rules the hub actually enforces
// on a history request, so a collector does not have to reverse-engineer them
// from a rejected response.
type HistoryPageConstraints struct {
	MaxCount       int      `json:"maxCount"`
	Modes          []string `json:"modes"`
	CursorTimezone string   `json:"cursorTimezone"`
}

// HistoryPageMetadata describes one returned history page so a collector can
// tell a complete page from a short one without guessing at cursor semantics.
// Verified stays false until an authorized real probe establishes the contract.
type HistoryPageMetadata struct {
	RequestedCount int  `json:"requestedCount"`
	ReturnedCount  int  `json:"returnedCount"`
	Truncated      bool `json:"truncated"`
	// AtCap means the page used the whole enforced budget, so more rows may
	// exist even though Truncated is false. A real probe (2026-12-05) returned
	// exactly 1000 rows for session=all while the day continued past the page,
	// so "not truncated" must never be read as "complete".
	AtCap       bool                   `json:"atCap,omitempty"`
	FirstTime   int64                  `json:"firstTime,omitempty"`
	LastTime    int64                  `json:"lastTime,omitempty"`
	Cursor      HistoryCursorContract  `json:"cursor"`
	Constraints HistoryPageConstraints `json:"constraints"`
	Verified    bool                   `json:"verified"`
}

// ValidateHistoryMode resolves the history request mode from explicit input and
// the provided parameters. An unknown mode is rejected instead of being silently
// reinterpreted, and the date/offset modes cannot be mixed with each other's
// parameters.
func ValidateHistoryMode(modeParam, start, end, datetime string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(modeParam)) {
	case "", "auto":
		if start != "" || end != "" {
			if start == "" || end == "" {
				return "", NewHubError(400, "INVALID_HISTORY_PARAMS", "date mode requires both start and end")
			}
			if datetime != "" {
				return "", NewHubError(400, "INVALID_HISTORY_PARAMS", "datetime cannot be combined with a date range")
			}
			return "date", nil
		}
		return "offset", nil
	case "date":
		if start == "" || end == "" {
			return "", NewHubError(400, "INVALID_HISTORY_PARAMS", "date mode requires both start and end")
		}
		if datetime != "" {
			return "", NewHubError(400, "INVALID_HISTORY_PARAMS", "datetime cannot be combined with a date range")
		}
		return "date", nil
	case "offset":
		if start != "" || end != "" {
			return "", NewHubError(400, "INVALID_HISTORY_PARAMS", "offset mode cannot carry start or end")
		}
		return "offset", nil
	default:
		return "", NewHubError(400, "INVALID_HISTORY_MODE", "mode must be offset, date or auto")
	}
}

// ValidateStrictHistoryParams applies the extra rules of contract=strict-v1: the
// mode must be explicit and each mode must carry its own required parameters.
// Legacy auto-detection stays available on the default contract.
func ValidateStrictHistoryParams(rawMode, mode, start, end, datetime string) error {
	// Auto-detection is a legacy convenience; strict mode needs the caller to say
	// which cursor it is advancing.
	switch strings.ToLower(strings.TrimSpace(rawMode)) {
	case "date", "offset":
	default:
		return NewHubError(400, "INVALID_HISTORY_MODE", "strict contract requires an explicit mode=date or mode=offset")
	}
	switch mode {
	case "date":
		if start == "" || end == "" {
			return NewHubError(400, "INVALID_HISTORY_PARAMS", "strict date mode requires both start and end")
		}
		if start > end {
			return NewHubError(400, "INVALID_HISTORY_PARAMS", "strict date mode requires start <= end")
		}
	case "offset":
		if datetime == "" {
			return NewHubError(400, "INVALID_HISTORY_PARAMS", "strict offset mode requires datetime")
		}
	default:
		return NewHubError(400, "INVALID_HISTORY_MODE", "strict contract requires an explicit mode=date or mode=offset")
	}
	return nil
}

func historyPageConstraints(maxCount int, cursorTimezone string) HistoryPageConstraints {
	if cursorTimezone == "" {
		cursorTimezone = HistoryCursorTimezoneUnknown
	}
	return HistoryPageConstraints{
		MaxCount:       maxCount,
		Modes:          []string{"offset", "date"},
		CursorTimezone: cursorTimezone,
	}
}

// NewHistoryPageMetadata records what one page actually returned. Truncated
// means fewer rows than requested; it may indicate the end of history, not a
// transport error, and is reported rather than inferred by the caller. The
// metadata must stay self-consistent with the constraints it publishes: a
// request above the enforced maximum is reported as the clamped count, otherwise
// "requestedCount" would advertise a request the hub never made.
func NewHistoryPageMetadata(requested, maxCount int, candles []NormalizedCandlestick, cursor HistoryCursorContract) HistoryPageMetadata {
	effective := requested
	if maxCount > 0 && effective > maxCount {
		effective = maxCount
	}
	if effective < 1 {
		effective = 1
	}
	m := HistoryPageMetadata{
		RequestedCount: effective,
		ReturnedCount:  len(candles),
		Truncated:      len(candles) < effective,
		AtCap:          maxCount > 0 && len(candles) >= maxCount,
		Cursor:         cursor,
		Constraints:    historyPageConstraints(maxCount, cursor.Timezone),
	}
	if len(candles) > 0 {
		first, last := candles[0].Time, candles[0].Time
		for _, candle := range candles[1:] {
			first = min(first, candle.Time)
			last = max(last, candle.Time)
		}
		m.FirstTime = first
		m.LastTime = last
	}
	return m
}

// UnverifiedHistoryCursorContract is the contract to report when nothing about
// the cursor has been proven against a real upstream.
func UnverifiedHistoryCursorContract(datetime string) HistoryCursorContract {
	return HistoryCursorContractFor(HistoryContractDeclaredUnverified, datetime)
}

func historyCursorDropsSeconds(datetime string) bool {
	const secondOffset = 17
	return len(datetime) >= secondOffset+2 && datetime[secondOffset:secondOffset+2] != "00"
}
