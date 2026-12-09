package native

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/historyapi"
	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/internal/engine"
	"github.com/One-Piecs/longbridge-hub/v3/internal/entitlement"
	"github.com/One-Piecs/longbridge-hub/v3/internal/transport/httpapi"
)

type parityProvider struct {
	blockedProvider
	pulls, probes atomic.Int32
}

func (p *parityProvider) Quotes(_ context.Context, ss []string) ([]hub.Quote, error) {
	p.pulls.Add(1)
	return []hub.Quote{{Symbol: ss[0], Last: "123", EventAt: 1700000000000, Source: "longbridge", Quality: "unknown"}}, nil
}
func (p *parityProvider) ProbeQuote(ctx context.Context, s string) ([]hub.Quote, error) {
	p.probes.Add(1)
	return []hub.Quote{{Symbol: s, Last: "123", EventAt: 1700000000000}}, nil
}

func TestNativeHTTPSharedSessionContract(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	h := DefaultHistoryConfig("fixture")
	h.RetentionAllowed = true
	qp := DefaultQuotePolicy()
	qp.PullsPerWindow = 3
	opts, err := options(Config{DataDir: t.TempDir(), History: h, QuotePolicy: qp})
	if err != nil {
		t.Fatal(err)
	}
	opts.ProviderLockDir = t.TempDir()
	src, p := &historyFixture{}, &parityProvider{}
	var refreshes atomic.Int32
	profile := entitlement.Unknown("profile_reported")
	profile.QuoteLevel = "fixture"
	profile.RefreshSupported = true
	e := newEngine(opts, func(context.Context) (engine.Connection, error) {
		return engine.Connection{Provider: p, Permissions: entitlement.New(profile, func(context.Context) (entitlement.Snapshot, error) { refreshes.Add(1); return profile, nil }),
			BindQuotes: func(func(hub.Quote)) {}, HistorySource: func(string, string) (historysync.Source, error) { return src, nil }}, nil
	})
	defer e.Close(context.Background())
	if err = e.Start(ctx); err != nil {
		t.Fatal(err)
	}
	// Borrow one session for the complete in-memory HTTP fixture. Do not
	// invoke HTTP after returning this borrow or shutting down the Engine.
	s, finish, err := e.borrow(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	defer finish()
	const token = "parity-fixture-token"
	hc := historyapi.Config{Token: token, Source: opts.Source, Scope: opts.Scope, Basis: opts.Basis}
	history, err := httpapi.HistoryHandler(s.History, hc, "", "")
	if err != nil {
		t.Fatal(err)
	}
	handler := httpapi.WithPermissionService(httpapi.CombineHandlers(hub.HandlerWithQuoteService(s.Quotes, token), history), token, "running", s.Entitlement)
	call := func(method, path, body string, status int, out any) {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body)).WithContext(ctx)
		req.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != status {
			t.Fatalf("%s %s: got %d want %d: %s", method, path, w.Code, status, w.Body.String())
		}
		if out != nil {
			if err := json.Unmarshal(w.Body.Bytes(), out); err != nil {
				t.Fatal(err)
			}
		}
	}
	caps, err := e.Capabilities(ctx)
	if err != nil || !caps.Persistence || caps.SchemaVersion != 6 || caps.HistoryBasis != "date-v1" || caps.ProductionReady || caps.AutomaticFallback {
		t.Fatal(caps, err)
	}
	var historyCaps historyapi.Capabilities
	call("GET", "/v3/capabilities", "", 200, &historyCaps)
	if historyCaps.Protocol != caps.APIMajor || historyCaps.Basis != caps.HistoryBasis || historyCaps.MinuteMaxDays != caps.MinuteMaxDays || historyCaps.NativeMaxDays != caps.NativeMaxDays {
		t.Fatal(caps, historyCaps)
	}
	q := HistoryQuery{Symbol: "US:AAPL", Period: "1m", Session: "regular", FromMS: 1700000000000, ToMS: 1700000120000}
	qs := fmt.Sprintf("symbol=US%%3AAAPL&period=1m&session=regular&adjustment=none&from=%d&to=%d", q.FromMS, q.ToMS)
	nativePlan, err := e.HistorySyncPlan(ctx, q, 0)
	if err != nil {
		t.Fatal(err)
	}
	var wirePlan SyncPlan
	call("GET", "/v3/sync-plan?"+qs+"&max_age_seconds=0", "", 200, &wirePlan)
	nativePlan.AsOf = 0
	wirePlan.AsOf = 0
	if !reflect.DeepEqual(nativePlan, wirePlan) || src.calls.Load() != 0 {
		t.Fatal(nativePlan, wirePlan)
	}
	if _, err = e.HistorySyncPlan(ctx, q, 86401); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	call("GET", "/v3/sync-plan?"+qs+"&max_age_seconds=86401", "", 400, nil)
	fill, err := e.SyncHistoryWithPriority(ctx, q, 0, PriorityPrefetch)
	if err != nil || !fill.Complete || src.calls.Load() != 1 {
		t.Fatal(fill, err)
	}
	nativeView, err := e.HistoryView(ctx, q, 10)
	if err != nil {
		t.Fatal(err)
	}
	var wireView CacheView
	call("GET", "/v3/history?"+qs+"&limit=10", "", 200, &wireView)
	if !reflect.DeepEqual(nativeView, wireView) {
		t.Fatal(nativeView, wireView)
	}
	compatQuery := CompatQuery{Symbol: "AAPL.US", Period: "1m", Start: "2023-11-14", End: "2023-11-14", Count: 10}
	nativeCompat, err := e.CompatDateHistory(ctx, compatQuery)
	if err != nil {
		t.Fatal(err)
	}
	var wireCompat CompatHistory
	compatPath := "/v3/compat/v2/history?symbol=AAPL.US&period=1m&adjust=none&session=intraday&mode=date&start=2023-11-14&end=2023-11-14&contract=cache-v3"
	call("GET", compatPath+"&count=10", "", 200, &wireCompat)
	if !reflect.DeepEqual(nativeCompat, wireCompat) || len(nativeCompat.Candles) != 2 || nativeCompat.Metadata.Verified || src.calls.Load() != 1 {
		t.Fatal(nativeCompat, wireCompat)
	}
	compatQuery.Count = 1
	if _, err = e.CompatDateHistory(ctx, compatQuery); !errors.Is(err, ErrCompatTruncated) {
		t.Fatal(err)
	}
	call("GET", compatPath+"&count=1", "", 422, nil)
	page, err := e.HistorySnapshot(ctx, q, 1, nil)
	if err != nil || len(page.Bars) != 1 || page.NextFrom == nil {
		t.Fatal(page, err)
	}
	eventToken := fmt.Sprintf("e1.%s.%s.%d", page.Cursor.DatabaseID, page.Cursor.DatasetHash, page.Cursor.EventID)
	snapshotToken := fmt.Sprintf("s1.%s.%s.%d.%d", page.Cursor.DatabaseID, page.Cursor.DatasetHash, page.Cursor.EventID, page.Cursor.CommitID)
	var wirePage struct {
		Cursor      string `json:"cursor"`
		EventCursor string `json:"event_cursor"`
		NextFrom    *int64 `json:"next_from"`
		Bars        []struct {
			Bar      hub.Bar `json:"bar"`
			CommitID string  `json:"commit_id"`
			Revision string  `json:"revision"`
		} `json:"bars"`
	}
	call("GET", "/v3/snapshot?"+qs+"&limit=1", "", 200, &wirePage)
	if wirePage.Cursor != snapshotToken || wirePage.EventCursor != eventToken || !reflect.DeepEqual(wirePage.NextFrom, page.NextFrom) || len(wirePage.Bars) != 1 || !reflect.DeepEqual(wirePage.Bars[0].Bar, page.Bars[0].Bar) || wirePage.Bars[0].CommitID != strconv.FormatInt(page.Bars[0].CommitID, 10) || wirePage.Bars[0].Revision != strconv.FormatInt(page.Bars[0].Revision, 10) {
		t.Fatal(wirePage, page)
	}
	var wireEvents struct {
		Cursor string            `json:"cursor"`
		Events []json.RawMessage `json:"events"`
		More   bool              `json:"more"`
	}
	call("GET", "/v3/revisions?symbol=AAPL.US&period=1m&session=regular&adjustment=none&cursor="+eventToken, "", 200, &wireEvents)
	tail, err := e.HistoryRevisions(ctx, HistoryDataset{"AAPL.US", "1m", "regular"}, &page.Cursor.EventCursor, 1000)
	if err != nil || len(tail.Events) != 0 || len(wireEvents.Events) != 0 || wireEvents.Cursor != eventToken || wireEvents.More {
		t.Fatal(tail, wireEvents, err)
	}
	call("GET", "/v3/revisions?symbol=MSFT.US&period=1m&session=regular&adjustment=none&cursor="+eventToken, "", 409, nil)
	if _, err = e.HistoryRevisions(ctx, HistoryDataset{"MSFT.US", "1m", "regular"}, &page.Cursor.EventCursor, 1000); !errors.Is(err, ErrCursor) {
		t.Fatal(err)
	}
	// Calendar fixture is a fully elapsed day, independent of the synced range.
	day := HistoryQuery{Symbol: "AAPL.US", Period: "1m", Session: "regular", FromMS: 1796101200000, ToMS: 1796187600000}
	const version = "longbridge-openapi-go-v0.31.0@2026-12-08"
	nativeAudit, err := e.AuditHistory(ctx, day, version)
	if err != nil {
		t.Fatal(err)
	}
	var wireAudit HistoryAudit
	call("GET", "/v3/audit?symbol=AAPL.US&period=1m&session=regular&adjustment=none&from=1796101200000&to=1796187600000&calendar_version=longbridge-openapi-go-v0.31.0%402026-12-08", "", 200, &wireAudit)
	nativeAudit.AsOf = 0
	wireAudit.AsOf = 0
	if !reflect.DeepEqual(nativeAudit, wireAudit) || src.calls.Load() != 1 {
		t.Fatal(nativeAudit, wireAudit)
	}
	if _, err = e.AuditHistory(ctx, day, "missing-version"); !errors.Is(err, ErrCalendarVersionUnavailable) {
		t.Fatal(err)
	}
	call("POST", "/v3/sync", fmt.Sprintf(`{"symbol":"AAPL.US","period":"1m","session":"regular","adjustment":"none","from":%d,"to":%d,"priority":"interactive"}`, q.FromMS, q.ToMS), 200, nil)
	if src.calls.Load() != 1 {
		t.Fatal("HTTP bypassed cached coverage")
	}
	nativeBudget, err := e.HistoryBudget(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var wireBudget HistoryBudget
	call("GET", "/v3/quota", "", 200, &wireBudget)
	nativeBudget.AsOf = 0
	wireBudget.AsOf = 0
	if !reflect.DeepEqual(nativeBudget, wireBudget) || nativeBudget.RequestsUsed != 1 {
		t.Fatal(nativeBudget, wireBudget)
	}
	nativeQuote, err := e.PullQuotes(ctx, []string{"US:AAPL"})
	if err != nil {
		t.Fatal(err)
	}
	var wireQuote []Quote
	call("GET", "/v3/quote?symbols=AAPL.US", "", 200, &wireQuote)
	if !reflect.DeepEqual(nativeQuote, wireQuote) || p.pulls.Load() != 2 {
		t.Fatal(nativeQuote, wireQuote)
	}
	probe, err := e.ProbePermission(ctx, "AAPL.US")
	if err != nil || probe.State != "quote_access_observed" || probe.RealtimeVerified {
		t.Fatal(probe, err)
	}
	if _, err = e.PullQuotes(ctx, []string{"AAPL.US"}); !errors.Is(err, ErrCapacity) {
		t.Fatal(err)
	}
	call("POST", "/v3/permissions/probe?symbol=AAPL.US", "", 429, nil)
	if p.probes.Load() != 1 {
		t.Fatal("probe budget bypass")
	}
	budget, err := e.QuoteBudget(ctx)
	if err != nil || budget["pulls_used"] != 3 {
		t.Fatal(budget, err)
	}
	var wireQB map[string]any
	call("GET", "/v3/quote-budget", "", 200, &wireQB)
	raw, _ := json.Marshal(budget)
	var nativeQB map[string]any
	_ = json.Unmarshal(raw, &nativeQB)
	if !reflect.DeepEqual(nativeQB, wireQB) {
		t.Fatal(nativeQB, wireQB)
	}
	snap, err := e.Permissions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var wirePerm struct {
		Permissions PermissionSnapshot `json:"permissions"`
	}
	call("GET", "/health?permissions=1", "", 200, &wirePerm)
	if !reflect.DeepEqual(snap, wirePerm.Permissions) {
		t.Fatal(snap, wirePerm)
	}
	if _, err = e.RefreshPermissions(ctx); err != nil {
		t.Fatal(err)
	}
	call("POST", "/v3/permissions/refresh", "", 429, nil)
	if refreshes.Load() != 1 {
		t.Fatal("permission refresh admission bypass")
	}
}
