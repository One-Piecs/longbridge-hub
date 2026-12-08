package calendar

import (
	"embed"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
)

// The committed provider snapshots are diagnostic inputs, not authoritative
// proof of instrument trading or bar completeness. Versions never auto-roll.
//
//go:embed testdata/*-2026.json
var bundledSnapshots embed.FS

var loadBundled = sync.OnceValues(func() (map[Market]*Calendar, error) {
	out := make(map[Market]*Calendar, 3)
	for _, market := range []Market{US, HK, CN} {
		raw, err := bundledSnapshots.ReadFile(fmt.Sprintf("testdata/%s-2026.json", market))
		if err != nil {
			return nil, err
		}
		var s Snapshot
		if err = json.Unmarshal(raw, &s); err != nil {
			return nil, err
		}
		if s.Market != market {
			return nil, fmt.Errorf("bundled calendar market mismatch")
		}
		c, err := New(s)
		if err != nil {
			return nil, err
		}
		out[market] = c
	}
	return out, nil
})

// BundledDiagnostic selects only an explicitly requested version. Callers must
// pass a canonical symbol. Dates outside snapshot coverage remain unknown.
func BundledDiagnostic(symbol, version string) (*Calendar, error) {
	var market Market
	switch {
	case strings.HasSuffix(symbol, ".US"):
		market = US
	case strings.HasSuffix(symbol, ".HK"):
		market = HK
	case strings.HasSuffix(symbol, ".SH"), strings.HasSuffix(symbol, ".SZ"):
		market = CN
	default:
		return nil, ErrOutOfCoverage
	}
	all, err := loadBundled()
	if err != nil {
		return nil, err
	}
	c := all[market]
	if c == nil || c.Version() != version {
		return nil, ErrOutOfCoverage
	}
	return c, nil
}
