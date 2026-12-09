package runtime

import (
	"bytes"
	"encoding/json"
	"testing"
)

// Force a conscious provenance review if the pinned SDK/protobuf surface
// changes. Do not infer native provider push from an added convenience API.
func TestPinnedCandleSDKSurface(t *testing.T) {
	want := candleSDKAudit{Mode: "compiled_sdk_surface_only", QuoteCallback: true, TradeCallback: true, HistoryByDate: true}
	if got := inspectCandleSDK(); got != want {
		t.Fatalf("candle SDK surface changed; review provenance: %+v", got)
	}
	var buf bytes.Buffer
	if e := writeCandleSDKAudit(&buf); e != nil {
		t.Fatal(e)
	}
	var got candleSDKAudit
	if e := json.Unmarshal(buf.Bytes(), &got); e != nil || got != want {
		t.Fatal(got, e)
	}
}
