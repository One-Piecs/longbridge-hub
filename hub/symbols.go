package hub

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

var (
	symbolRe   = regexp.MustCompile(`^[A-Z0-9._-]+\.(US|HK|SH|SZ)$`)
	digitsOnly = regexp.MustCompile(`^\d+$`)
	cnDigits   = regexp.MustCompile(`^\d{6}$`)
	dateRe     = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}$`)
	datetimeRe = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}:\d{2})?$`)
)

var periodMap = map[string]PeriodKey{
	"1m":      Period1m,
	"min_1":   Period1m,
	"2m":      Period2m,
	"min_2":   Period2m,
	"3m":      Period3m,
	"min_3":   Period3m,
	"5m":      Period5m,
	"min_5":   Period5m,
	"10m":     Period10m,
	"min_10":  Period10m,
	"15m":     Period15m,
	"min_15":  Period15m,
	"20m":     Period20m,
	"min_20":  Period20m,
	"30m":     Period30m,
	"min_30":  Period30m,
	"45m":     Period45m,
	"min_45":  Period45m,
	"1h":      Period1h,
	"60m":     Period1h,
	"min_60":  Period1h,
	"2h":      Period2h,
	"min_120": Period2h,
	"3h":      Period3h,
	"min_180": Period3h,
	"4h":      Period4h,
	"min_240": Period4h,
	"1d":      Period1d,
	"day":     Period1d,
	"1w":      Period1w,
	"week":    Period1w,
	"1M":      Period1M,
	"month":   Period1M,
	"1Q":      Period1Q,
	"quarter": Period1Q,
	"1y":      Period1y,
	"year":    Period1y,
}

var validChannels = map[SubscribeChannel]struct{}{
	ChannelQuote:   {},
	ChannelDepth:   {},
	ChannelTrades:  {},
	ChannelBrokers: {},
}

var validCalcIndexes = map[CalcIndexKey]struct{}{
	CalcLastDone:              {},
	CalcChangeValue:           {},
	CalcChangeRate:            {},
	CalcVolume:                {},
	CalcTurnover:              {},
	CalcYtdChangeRate:         {},
	CalcTurnoverRate:          {},
	CalcTotalMarketValue:      {},
	CalcCapitalFlow:           {},
	CalcAmplitude:             {},
	CalcVolumeRatio:           {},
	CalcPeTtmRatio:            {},
	CalcPbRatio:               {},
	CalcDividendRatioTtm:      {},
	CalcFiveDayChangeRate:     {},
	CalcTenDayChangeRate:      {},
	CalcHalfYearChangeRate:    {},
	CalcFiveMinutesChangeRate: {},
}

// DefaultCalcIndexes lists default indexes queried when callers omit `indexes`.
var DefaultCalcIndexes = []CalcIndexKey{
	CalcLastDone,
	CalcChangeValue,
	CalcChangeRate,
	CalcVolume,
	CalcTurnover,
	CalcTurnoverRate,
	CalcTotalMarketValue,
	CalcPeTtmRatio,
	CalcPbRatio,
	CalcDividendRatioTtm,
}

// NormalizeSymbol validates and canonicalizes a US/HK/CN ticker symbol.
// Leading zeros on numeric HK equities (00700.HK -> 700.HK) are stripped.
func NormalizeSymbol(raw string) (string, error) {
	upper := strings.ToUpper(strings.TrimSpace(raw))
	if !symbolRe.MatchString(upper) {
		return "", NewHubError(
			400,
			"INVALID_SYMBOL",
			fmt.Sprintf("Invalid symbol %q. Expected suffix .US, .HK, .SH, or .SZ", raw),
		)
	}
	dotIdx := strings.LastIndexByte(upper, '.')
	code := upper[:dotIdx]
	suffix := upper[dotIdx+1:]
	if code == "" {
		return "", NewHubError(400, "INVALID_SYMBOL", fmt.Sprintf("Invalid symbol %q", raw))
	}
	if suffix == "HK" && digitsOnly.MatchString(code) {
		stripped := strings.TrimLeft(code, "0")
		if stripped == "" {
			return "", NewHubError(400, "INVALID_SYMBOL", fmt.Sprintf("Invalid HK symbol %q", raw))
		}
		return stripped + ".HK", nil
	}
	if (suffix == "SH" || suffix == "SZ") && !cnDigits.MatchString(code) {
		return "", NewHubError(
			400,
			"INVALID_SYMBOL",
			fmt.Sprintf("Invalid CN symbol %q. Expected 6-digit code with .SH or .SZ", raw),
		)
	}
	return code + "." + suffix, nil
}

// NormalizeSymbols parses, normalizes, and deduplicates comma-separated symbols.
func NormalizeSymbols(raw string, maxCount int) ([]string, error) {
	return NormalizeSymbolList([]string{raw}, maxCount)
}

// NormalizeSymbolList normalizes strings that may themselves be comma-separated.
func NormalizeSymbolList(entries []string, maxCount int) ([]string, error) {
	if maxCount <= 0 {
		maxCount = 500
	}
	result := make([]string, 0, len(entries))
	for _, entry := range entries {
		for token := range strings.SplitSeq(entry, ",") {
			trimmed := strings.TrimSpace(token)
			if trimmed == "" {
				continue
			}
			normalized, err := NormalizeSymbol(trimmed)
			if err != nil {
				return nil, err
			}
			if !slices.Contains(result, normalized) {
				result = append(result, normalized)
			}
		}
	}
	if len(result) == 0 {
		return nil, NewHubError(400, "MISSING_SYMBOLS", "At least one valid symbol is required")
	}
	if len(result) > maxCount {
		return nil, NewHubError(
			400,
			"TOO_MANY_SYMBOLS",
			fmt.Sprintf("At most %d symbols may be requested at once", maxCount),
		)
	}
	return result, nil
}

// DetectMarket derives US/HK/CN from a canonical ticker suffix.
func DetectMarket(symbol string) (MarketCode, error) {
	upper := strings.ToUpper(symbol)
	switch {
	case strings.HasSuffix(upper, ".US"):
		return MarketUS, nil
	case strings.HasSuffix(upper, ".HK"):
		return MarketHK, nil
	case strings.HasSuffix(upper, ".SH"), strings.HasSuffix(upper, ".SZ"):
		return MarketCN, nil
	default:
		return "", NewHubError(400, "INVALID_SYMBOL", fmt.Sprintf("Unsupported market for symbol %q", symbol))
	}
}

// MustDetectMarket returns the market code assuming a pre-validated symbol.
func MustDetectMarket(symbol string) MarketCode {
	m, err := DetectMarket(symbol)
	if err != nil {
		return MarketUS
	}
	return m
}

// ParsePeriod parses a period string into canonical PeriodKey.
func ParsePeriod(raw string, fallback PeriodKey) (PeriodKey, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fallback, nil
	}
	if exact, ok := periodMap[trimmed]; ok {
		return exact, nil
	}
	lower := strings.ToLower(trimmed)
	if matched, ok := periodMap[lower]; ok {
		return matched, nil
	}
	return "", NewHubError(400, "INVALID_PERIOD", fmt.Sprintf("Unsupported period %q", raw))
}

// ParseSessionMode returns session mode; US defaults to "all", HK/CN always "intraday".
func ParseSessionMode(raw string, market MarketCode) (SessionMode, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		if market == MarketUS {
			return SessionAll, nil
		}
		return SessionIntraday, nil
	}
	lower := strings.ToLower(trimmed)
	if lower != string(SessionIntraday) && lower != string(SessionAll) {
		return "", NewHubError(400, "INVALID_SESSION", fmt.Sprintf("Unsupported session %q (use intraday or all)", raw))
	}
	if market == MarketUS {
		return SessionMode(lower), nil
	}
	return SessionIntraday, nil
}

// ParseAdjustMode validates none vs forward price adjustment.
func ParseAdjustMode(raw string) (AdjustMode, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return AdjustNone, nil
	}
	switch strings.ToLower(trimmed) {
	case "none", "noadjust", "no":
		return AdjustNone, nil
	case "forward", "forwardadjust":
		return AdjustForward, nil
	default:
		return "", NewHubError(400, "INVALID_ADJUST", fmt.Sprintf("Unsupported adjust mode %q (use none or forward)", raw))
	}
}

// ParseMarketParam parses US, HK, or CN.
func ParseMarketParam(raw string) (MarketCode, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", NewHubError(400, "MISSING_MARKET", "market query parameter is required (US, HK, or CN)")
	}
	upper := strings.ToUpper(trimmed)
	switch upper {
	case "US":
		return MarketUS, nil
	case "HK":
		return MarketHK, nil
	case "CN":
		return MarketCN, nil
	default:
		return "", NewHubError(400, "INVALID_MARKET", fmt.Sprintf("Unsupported market %q (use US, HK, or CN)", raw))
	}
}

// ParseDateParam strictly validates a YYYY-MM-DD calendar date.
func ParseDateParam(raw, fieldName string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", NewHubError(400, "MISSING_DATE", fmt.Sprintf("%s is required (YYYY-MM-DD)", fieldName))
	}
	if !dateRe.MatchString(trimmed) {
		return "", NewHubError(400, "INVALID_DATE", fmt.Sprintf("Invalid %s %q (expected YYYY-MM-DD)", fieldName, raw))
	}
	if _, err := time.Parse("2006-01-02", trimmed); err != nil {
		return "", NewHubError(400, "INVALID_DATE", fmt.Sprintf("Invalid calendar date %q", raw))
	}
	return trimmed, nil
}

// ParseOptionalDateParam parses an optional YYYY-MM-DD query parameter.
func ParseOptionalDateParam(raw, fieldName string) (string, error) {
	if strings.TrimSpace(raw) == "" {
		return "", nil
	}
	return ParseDateParam(raw, fieldName)
}

// ParseOptionalDatetimeParam parses YYYY-MM-DD or YYYY-MM-DD[T ]HH:mm:ss.
func ParseOptionalDatetimeParam(raw, fieldName string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", nil
	}
	if !datetimeRe.MatchString(trimmed) {
		return "", NewHubError(
			400,
			"INVALID_DATETIME",
			fmt.Sprintf("Invalid %s %q (expected YYYY-MM-DD or YYYY-MM-DDTHH:mm:ss)", fieldName, raw),
		)
	}
	datePart := trimmed[:10]
	if _, err := ParseDateParam(datePart, fieldName); err != nil {
		return "", err
	}
	if len(trimmed) > len(datePart) {
		if err := validateClockPart(trimmed[len(datePart)+1:], fieldName, raw); err != nil {
			return "", err
		}
	}
	return strings.Replace(trimmed, " ", "T", 1), nil
}

// validateClockPart rejects out-of-range HH:mm:ss so an ambiguous cursor is never
// silently rewritten into a different minute.
func validateClockPart(clock, fieldName, raw string) error {
	parts := strings.Split(clock, ":")
	if len(parts) != 3 {
		return NewHubError(400, "INVALID_DATETIME", fmt.Sprintf("Invalid %s %q (expected YYYY-MM-DDTHH:mm:ss)", fieldName, raw))
	}
	limits := []int{23, 59, 59}
	for i, part := range parts {
		value, err := strconv.Atoi(part)
		if err != nil || value < 0 || value > limits[i] {
			return NewHubError(400, "INVALID_DATETIME", fmt.Sprintf("Invalid %s %q (time component out of range)", fieldName, raw))
		}
	}
	return nil
}

// ParseChannels normalizes WS subscribe channel names, defaulting to ["quote"].
func ParseChannels(raw []string, provided bool) ([]SubscribeChannel, error) {
	if !provided {
		return []SubscribeChannel{ChannelQuote}, nil
	}
	seen := make([]SubscribeChannel, 0, len(raw))
	for _, entry := range raw {
		ch := SubscribeChannel(strings.ToLower(strings.TrimSpace(entry)))
		if _, ok := validChannels[ch]; !ok {
			return nil, NewHubError(400, "INVALID_CHANNELS", fmt.Sprintf("Unsupported channel %q", entry))
		}
		if !slices.Contains(seen, ch) {
			seen = append(seen, ch)
		}
	}
	if len(seen) == 0 {
		return []SubscribeChannel{ChannelQuote}, nil
	}
	return seen, nil
}

// ParseCalcIndexes parses comma-separated calc index keys.
func ParseCalcIndexes(raw string) ([]CalcIndexKey, error) {
	if strings.TrimSpace(raw) == "" {
		return slices.Clone(DefaultCalcIndexes), nil
	}
	seen := make([]CalcIndexKey, 0)
	for token := range strings.SplitSeq(raw, ",") {
		key := CalcIndexKey(strings.ToLower(strings.TrimSpace(token)))
		if key == "" {
			continue
		}
		if _, ok := validCalcIndexes[key]; !ok {
			return nil, NewHubError(400, "INVALID_INDEX", fmt.Sprintf("Unsupported calc index %q", token))
		}
		if !slices.Contains(seen, key) {
			seen = append(seen, key)
		}
	}
	if len(seen) == 0 {
		return slices.Clone(DefaultCalcIndexes), nil
	}
	return seen, nil
}

// ParsePositiveInt parses a bounded integer query parameter.
func ParsePositiveInt(raw string, fallback, minVal, maxVal int, fieldName string) (int, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(trimmed)
	if err != nil || n < minVal || n > maxVal {
		return 0, NewHubError(
			400,
			"INVALID_NUMBER",
			fmt.Sprintf("%s must be an integer between %d and %d", fieldName, minVal, maxVal),
		)
	}
	return n, nil
}

func normalizeNewsLanguage(raw string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "zh", "zh-cn", "zh-hans":
		return "zh-CN", true
	case "zh-hk", "zh-tw", "zh-hant":
		return "zh-HK", true
	case "en", "en-us", "en-gb":
		return "en", true
	default:
		return "", false
	}
}

// ParseNewsLanguage normalizes an Accept-Language selector for Longbridge content
// requests, falling back to fallback (or zh-CN) when raw is empty.
func ParseNewsLanguage(raw, fallback string) (string, error) {
	if strings.TrimSpace(raw) == "" {
		if lang, ok := normalizeNewsLanguage(fallback); ok {
			return lang, nil
		}
		return "zh-CN", nil
	}
	if lang, ok := normalizeNewsLanguage(raw); ok {
		return lang, nil
	}
	return "", NewHubError(
		400,
		"INVALID_PARAMETER",
		fmt.Sprintf("Invalid lang %q. Expected zh-CN, zh-HK, or en", raw),
	)
}
