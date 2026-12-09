package historyapi

import (
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestDailySnapshotSpanIsCacheOnly(t *testing.T) {
	const day = int64(24 * time.Hour / time.Millisecond)
	for _, tc := range []struct {
		period, session, adjust string
		days                    int64
		wide                    bool
		ok                      bool
	}{
		{"1d", "regular", "none", 730, true, true},
		{"1d", "regular", "none", 731, true, false},
		{"1d", "regular", "none", 32, false, false},
		{"1m", "regular", "none", 32, false, false},
		{"1d", "regular", "forward", 32, false, false},
		{"1d", "all", "none", 32, false, false},
	} {
		q := request{Symbol: "AAPL.US", Period: tc.period, Session: tc.session, Adjustment: tc.adjust, From: day, To: (tc.days + 1) * day}
		span := maxSpan
		if tc.wide {
			span = maxDailySnapshotSpan
		}
		_, i, e := q.datasetWithSpan(cfg, span)
		if (e == nil) != tc.ok {
			t.Fatal(tc, i, e)
		}
		if tc.ok && i != (storage.Interval{Start: q.From, End: q.To}) {
			t.Fatal(i)
		}
		if tc.days > 31 {
			if _, _, e = q.dataset(cfg); e == nil {
				t.Fatal("legacy/provider range expanded", tc)
			}
		}
	}
}
