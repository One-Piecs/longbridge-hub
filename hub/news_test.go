package hub

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	lb "github.com/longbridge/openapi-go"
	lbhttp "github.com/longbridge/openapi-go/http"
)

type newsTestUpstream struct {
	*mockServerUpstream
	newsFn func(ctx context.Context, symbol, language string) ([]NormalizedNewsItem, error)
}

func (u *newsTestUpstream) News(ctx context.Context, symbol, language string) ([]NormalizedNewsItem, error) {
	return u.newsFn(ctx, symbol, language)
}

func TestParseNewsLanguage(t *testing.T) {
	cases := []struct {
		raw      string
		fallback string
		want     string
		wantErr  bool
	}{
		{"", "", "zh-CN", false},
		{"", "en-US", "en", false},
		{"", "zh-Hant", "zh-HK", false},
		{"zh-Hans", "en", "zh-CN", false},
		{"zh", "en", "zh-CN", false},
		{"ZH-HK", "zh-CN", "zh-HK", false},
		{"en", "zh-CN", "en", false},
		{"en-gb", "zh-CN", "en", false},
		{"fr-FR", "zh-CN", "", true},
	}
	for _, tc := range cases {
		got, err := ParseNewsLanguage(tc.raw, tc.fallback)
		if tc.wantErr {
			if err == nil {
				t.Errorf("ParseNewsLanguage(%q, %q) = %q, want error", tc.raw, tc.fallback, got)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Errorf("ParseNewsLanguage(%q, %q) = (%q, %v), want (%q, nil)", tc.raw, tc.fallback, got, err, tc.want)
		}
	}
}

func TestGatewayGetNewsCacheSingleflightAndUnsupported(t *testing.T) {
	cfg := makeTestConfig("secret")
	t.Run("unsupported", func(t *testing.T) {
		gw := NewMarketGateway(MarketGatewayOptions{
			Upstream: &mockServerUpstream{meta: UpstreamMeta{Ready: true, Status: "connected"}},
			Config:   cfg,
		})
		defer gw.Close()
		_, _, err := gw.GetNews(t.Context(), "AAPL.US", "zh-CN", false, PriorityHigh)
		if err == nil {
			t.Fatal("expected error for upstream without News")
		}
		hubErr, ok := err.(*HubError)
		if !ok || hubErr.Status != 501 || hubErr.Code != "NEWS_UNSUPPORTED" {
			t.Fatalf("unexpected error: %#v", err)
		}
	})

	t.Run("cache-refresh-singleflight", func(t *testing.T) {
		var calls atomic.Int32
		gate := make(chan struct{})
		var releaseOnce sync.Once
		nowMu := sync.Mutex{}
		now := time.Unix(1700000000, 0)

		up := &newsTestUpstream{
			mockServerUpstream: &mockServerUpstream{meta: UpstreamMeta{Ready: true, Status: "connected"}},
			newsFn: func(ctx context.Context, symbol, language string) ([]NormalizedNewsItem, error) {
				n := calls.Add(1)
				if n == 1 {
					<-gate
				}
				return []NormalizedNewsItem{{
					ID:          fmt.Sprintf("%d", n),
					Title:       symbol + ":" + language,
					URL:         "https://longbridge.cn/news/1",
					PublishedAt: 1700000000 + int64(n),
				}}, nil
			},
		}
		gw := NewMarketGateway(MarketGatewayOptions{
			Upstream: up,
			Config:   cfg,
			Now: func() time.Time {
				nowMu.Lock()
				defer nowMu.Unlock()
				return now
			},
		})
		defer gw.Close()

		// Two concurrent cache misses share one upstream call via singleflight.
		type res struct {
			items  []NormalizedNewsItem
			cached bool
			err    error
		}
		ch := make(chan res, 2)
		for range 2 {
			go func() {
				items, cached, err := gw.GetNews(t.Context(), "GOOGL.US", "zh-CN", false, PriorityHigh)
				ch <- res{items, cached, err}
			}()
		}
		time.Sleep(30 * time.Millisecond)
		releaseOnce.Do(func() { close(gate) })
		for range 2 {
			r := <-ch
			if r.err != nil || r.cached || len(r.items) != 1 || r.items[0].ID != "1" {
				t.Fatalf("concurrent fetch result = %+v", r)
			}
		}
		if got := calls.Load(); got != 1 {
			t.Fatalf("upstream calls = %d, want 1", got)
		}

		// Subsequent request hits TTL cache.
		items, cached, err := gw.GetNews(t.Context(), "GOOGL.US", "zh-CN", false, PriorityHigh)
		if err != nil || !cached || len(items) != 1 || items[0].ID != "1" {
			t.Fatalf("cache hit = (%+v, cached=%v, err=%v)", items, cached, err)
		}
		if got := calls.Load(); got != 1 {
			t.Fatalf("upstream calls after hit = %d, want 1", got)
		}

		// refresh=true bypasses cache and updates it.
		items, cached, err = gw.GetNews(t.Context(), "GOOGL.US", "zh-CN", true, PriorityHigh)
		if err != nil || cached || len(items) != 1 || items[0].ID != "2" {
			t.Fatalf("refresh = (%+v, cached=%v, err=%v)", items, cached, err)
		}
		if got := calls.Load(); got != 2 {
			t.Fatalf("upstream calls after refresh = %d, want 2", got)
		}

		// After TTL expires, cache misses again.
		nowMu.Lock()
		now = now.Add(defaultNewsTTL + time.Second)
		nowMu.Unlock()
		items, cached, err = gw.GetNews(t.Context(), "GOOGL.US", "zh-CN", false, PriorityHigh)
		if err != nil || cached || len(items) != 1 || items[0].ID != "3" {
			t.Fatalf("after TTL = (%+v, cached=%v, err=%v)", items, cached, err)
		}
	})
}

func TestNewsHTTPRoute(t *testing.T) {
	up := &newsTestUpstream{
		mockServerUpstream: &mockServerUpstream{meta: UpstreamMeta{Ready: true, Status: "connected", AuthMode: "oauth"}},
		newsFn: func(ctx context.Context, symbol, language string) ([]NormalizedNewsItem, error) {
			return []NormalizedNewsItem{{
				ID:          "307841392",
				Title:       "Headline " + language,
				Description: "Summary",
				URL:         "https://longbridge.cn/news/307841392",
				PublishedAt: 1796499905,
			}}, nil
		},
	}
	cfg := makeTestConfig("secret-hub-token")
	gw := NewMarketGateway(MarketGatewayOptions{Upstream: up, Config: cfg})
	srv := NewHubServer(gw, cfg)
	addrs, err := srv.Start()
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = srv.Stop(t.Context()) }()
	baseURL := fmt.Sprintf("http://127.0.0.1:%d", addrs[0].Port)

	// 401 unauthorized
	unauthResp := doAuthGET(t, baseURL+"/v1/news?symbol=GOOGL.US", "wrong")
	unauthResp.Body.Close()
	if unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauth status = %d, want 401", unauthResp.StatusCode)
	}

	// 400 invalid symbol / lang
	badSym := doAuthGET(t, baseURL+"/v1/news?symbol=INVALID", "secret-hub-token")
	badSym.Body.Close()
	if badSym.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad symbol status = %d, want 400", badSym.StatusCode)
	}
	badLang := doAuthGET(t, baseURL+"/v1/news?symbol=GOOGL.US&lang=ja", "secret-hub-token")
	badLang.Body.Close()
	if badLang.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad lang status = %d, want 400", badLang.StatusCode)
	}

	// 200 valid
	okResp := doAuthGET(t, baseURL+"/v1/news?symbol=00700.HK&lang=en", "secret-hub-token")
	if okResp.StatusCode != http.StatusOK {
		okResp.Body.Close()
		t.Fatalf("valid status = %d, want 200", okResp.StatusCode)
	}
	var payload struct {
		Symbol   string               `json:"symbol"`
		Market   MarketCode           `json:"market"`
		Language string               `json:"language"`
		Cached   bool                 `json:"cached"`
		Items    []NormalizedNewsItem `json:"items"`
	}
	readJSONBody(t, okResp, &payload)
	if payload.Symbol != "700.HK" || payload.Market != MarketHK || payload.Language != "en" || payload.Cached {
		t.Fatalf("unexpected envelope: %+v", payload)
	}
	if len(payload.Items) != 1 || payload.Items[0].ID != "307841392" || payload.Items[0].PublishedAt != 1796499905 {
		t.Fatalf("unexpected items: %+v", payload.Items)
	}

	// 501 unsupported when upstream does not implement UpstreamNewsClient
	gwUnsup := NewMarketGateway(MarketGatewayOptions{
		Upstream: &mockServerUpstream{meta: UpstreamMeta{Ready: true, Status: "connected"}},
		Config:   cfg,
	})
	srvUnsup := NewHubServer(gwUnsup, cfg)
	addrsUnsup, err := srvUnsup.Start()
	if err != nil {
		t.Fatalf("Start unsup: %v", err)
	}
	defer func() { _ = srvUnsup.Stop(t.Context()) }()
	unsupResp := doAuthGET(t, fmt.Sprintf("http://127.0.0.1:%d/v1/news?symbol=GOOGL.US", addrsUnsup[0].Port), "secret-hub-token")
	unsupResp.Body.Close()
	if unsupResp.StatusCode != http.StatusNotImplemented {
		t.Fatalf("unsupported status = %d, want 501", unsupResp.StatusCode)
	}
}

func TestLongbridgeUpstreamNewsHeadersAndDecode(t *testing.T) {
	var seenPath string
	var seenAcceptLang []string
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenPath = r.URL.Path
		seenAcceptLang = r.Header.Values("Accept-Language")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"code":    0,
			"message": "success",
			"data": map[string]any{
				"items": []map[string]any{
					{
						"id":             "307841392",
						"title":          "News Title",
						"description":    "News Summary",
						"url":            "https://longbridge.cn/news/307841392",
						"published_at":   "1796499905",
						"comments_count": 3,
						"likes_count":    7,
						"shares_count":   2,
					},
				},
			},
		})
	}))
	defer apiSrv.Close()

	httpCli, err := lbhttp.New(
		lbhttp.WithURL(apiSrv.URL),
		lbhttp.WithAppKey("app-key"),
		lbhttp.WithAppSecret("app-secret"),
		lbhttp.WithAccessToken("access-tok"),
		lbhttp.WithLanguage(lb.LanguageZHCN),
	)
	if err != nil {
		t.Fatalf("lbhttp.New: %v", err)
	}
	up := &LongbridgeUpstream{
		config:     HubConfig{Language: "zh-CN"},
		httpClient: httpCli,
	}

	items, err := up.News(t.Context(), "GOOGL.US", "en")
	if err != nil {
		t.Fatalf("News(en): %v", err)
	}
	if seenPath != "/v1/content/GOOGL.US/news" {
		t.Fatalf("path = %q, want /v1/content/GOOGL.US/news", seenPath)
	}
	if len(seenAcceptLang) != 1 || seenAcceptLang[0] != "en" {
		t.Fatalf("Accept-Language values = %q, want single [en]", seenAcceptLang)
	}
	if len(items) != 1 || items[0].ID != "307841392" || items[0].PublishedAt != 1796499905 || items[0].LikesCount != 7 {
		t.Fatalf("items = %+v", items)
	}

	// Empty language uses upstream config fallback ("zh-CN") and avoids duplicate Accept-Language headers.
	items, err = up.News(t.Context(), "GOOGL.US", "")
	if err != nil {
		t.Fatalf("News(fallback): %v", err)
	}
	if len(seenAcceptLang) != 1 || seenAcceptLang[0] != "zh-CN" {
		t.Fatalf("Accept-Language fallback values = %q, want single [zh-CN]", seenAcceptLang)
	}
}
