package hub

import "strings"

// The vendor offset cursor is addressed by a calendar date plus HH:mm text. The
// hub has not yet probed a live, already-closed regular session, so it cannot
// assert which timezone that text is interpreted in, whether the boundary minute
// is inclusive, or how duplicate/stalled minutes behave.
//
// Rather than inferring those semantics from upstream payloads, the contract is
// recorded explicitly and every unverified dimension stays UNKNOWN. History
// evidence remains BLOCKED until an authorized real probe runs.
const (
	// HistoryContractVersion identifies the cursor contract the hub asserts.
	HistoryContractVersion = "r0-unverified"

	// HistoryCursorTimezoneUnknown marks unverified cursor timezone semantics.
	HistoryCursorTimezoneUnknown = "UNKNOWN"

	// HistoryCursorBoundaryUnknown marks unverified boundary inclusivity.
	HistoryCursorBoundaryUnknown = "UNKNOWN"
)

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

func unverifiedHistoryConstraints(maxCount int) HistoryPageConstraints {
	return HistoryPageConstraints{
		MaxCount:       maxCount,
		Modes:          []string{"offset", "date"},
		CursorTimezone: HistoryCursorTimezoneUnknown,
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
		Constraints:    unverifiedHistoryConstraints(maxCount),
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
	return HistoryCursorContract{
		Timezone:       HistoryCursorTimezoneUnknown,
		Boundary:       HistoryCursorBoundaryUnknown,
		Version:        HistoryContractVersion,
		Input:          datetime,
		SecondsDropped: historyCursorDropsSeconds(datetime),
	}
}

func historyCursorDropsSeconds(datetime string) bool {
	const secondOffset = 17
	return len(datetime) >= secondOffset+2 && datetime[secondOffset:secondOffset+2] != "00"
}
