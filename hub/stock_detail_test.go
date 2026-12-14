package hub

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	lb "github.com/longbridge/openapi-go"
	lbhttp "github.com/longbridge/openapi-go/http"
)

type stockDetailTestUpstream struct {
	*mockServerUpstream
	detailFn func(ctx context.Context, symbol, language string) (NormalizedStockDetail, error)
}

func (u *stockDetailTestUpstream) StockDetail(ctx context.Context, symbol, language string) (NormalizedStockDetail, error) {
	return u.detailFn(ctx, symbol, language)
}

func TestGatewayAndHTTPStockDetailRoute(t *testing.T) {
	cfg := makeTestConfig("secret-detail-token")

	t.Run("unsupported", func(t *testing.T) {
		gw := NewMarketGateway(MarketGatewayOptions{
			Upstream:          &mockServerUpstream{meta: UpstreamMeta{Ready: true, Status: "connected"}},
			Config:            cfg,
			DisableCNFallback: true,
		})
		defer gw.Close()
		_, _, err := gw.GetStockDetail(t.Context(), "AAPL.US", "zh-CN", false, PriorityHigh)
		if err == nil {
			t.Fatal("expected error for upstream without StockDetail")
		}
		hubErr, ok := err.(*HubError)
		if !ok || hubErr.Status != 501 || hubErr.Code != "STOCK_DETAIL_UNSUPPORTED" {
			t.Fatalf("unexpected error: %#v", err)
		}
	})

	t.Run("cache-refresh-singleflight", func(t *testing.T) {
		var calls atomic.Int32
		gate := make(chan struct{})
		var releaseOnce sync.Once
		nowMu := sync.Mutex{}
		now := time.Unix(1700000000, 0)

		up := &stockDetailTestUpstream{
			mockServerUpstream: &mockServerUpstream{meta: UpstreamMeta{Ready: true, Status: "connected"}},
			detailFn: func(ctx context.Context, symbol, language string) (NormalizedStockDetail, error) {
				n := calls.Add(1)
				if n == 1 {
					<-gate
				}
				return NormalizedStockDetail{
					Symbol:    symbol,
					Market:    MustDetectMarket(symbol),
					Language:  language,
					FetchedAt: now.Unix(),
					Sources:   []string{"longbridge"},
					Profile:   &StockProfileInfo{Name: fmt.Sprintf("Call%d", n), Industry: "Tech"},
				}, nil
			},
		}
		gw := NewMarketGateway(MarketGatewayOptions{
			Upstream:          up,
			Config:            cfg,
			DisableCNFallback: true,
			Now: func() time.Time {
				nowMu.Lock()
				defer nowMu.Unlock()
				return now
			},
		})
		defer gw.Close()

		type res struct {
			d      NormalizedStockDetail
			cached bool
			err    error
		}
		ch := make(chan res, 2)
		for range 2 {
			go func() {
				d, cached, err := gw.GetStockDetail(t.Context(), "AAPL.US", "zh-CN", false, PriorityHigh)
				ch <- res{d, cached, err}
			}()
		}
		time.Sleep(30 * time.Millisecond)
		releaseOnce.Do(func() { close(gate) })
		for range 2 {
			r := <-ch
			if r.err != nil || r.cached || r.d.Profile == nil || r.d.Profile.Name != "Call1" {
				t.Fatalf("concurrent fetch = %+v", r)
			}
		}
		if got := calls.Load(); got != 1 {
			t.Fatalf("upstream calls = %d, want 1", got)
		}

		// Cache hit returns cloned value with cached=true.
		d, cached, err := gw.GetStockDetail(t.Context(), "AAPL.US", "zh-CN", false, PriorityHigh)
		if err != nil || !cached || d.Profile.Name != "Call1" {
			t.Fatalf("cache hit = (%+v, %v, %v)", d, cached, err)
		}
		d.Profile.Name = "mutated"
		d2, cached2, _ := gw.GetStockDetail(t.Context(), "AAPL.US", "zh-CN", false, PriorityHigh)
		if !cached2 || d2.Profile.Name != "Call1" {
			t.Fatalf("cache mutation leaked: %+v", d2.Profile)
		}

		// refresh=true bypasses cache.
		d, cached, err = gw.GetStockDetail(t.Context(), "AAPL.US", "zh-CN", true, PriorityHigh)
		if err != nil || cached || d.Profile.Name != "Call2" {
			t.Fatalf("refresh = (%+v, %v, %v)", d, cached, err)
		}

		// TTL expiration misses cache.
		nowMu.Lock()
		now = now.Add(defaultStockDetailTTL + time.Second)
		nowMu.Unlock()
		d, cached, err = gw.GetStockDetail(t.Context(), "AAPL.US", "zh-CN", false, PriorityHigh)
		if err != nil || cached || d.Profile.Name != "Call3" {
			t.Fatalf("after TTL = (%+v, %v, %v)", d, cached, err)
		}
	})

	t.Run("http-route-and-cn-fallback", func(t *testing.T) {
		emSrv := newMockEastmoneyServer(t, false)
		defer emSrv.Close()
		emFB := &EastmoneyCNFallback{BaseURL: emSrv.URL, HTTP: emSrv.Client()}

		up := &stockDetailTestUpstream{
			mockServerUpstream: &mockServerUpstream{meta: UpstreamMeta{Ready: true, Status: "connected"}},
			detailFn: func(ctx context.Context, symbol, language string) (NormalizedStockDetail, error) {
				epsTTM := 65.0
				dps := 52.0
				pe := 23.4
				return NormalizedStockDetail{
					Symbol:    symbol,
					Market:    MustDetectMarket(symbol),
					Language:  language,
					FetchedAt: 1797200000,
					Sources:   []string{"longbridge"},
					Stats: &StockKeyStats{
						PETTM:            &pe,
						EPSTTM:           &epsTTM,
						DividendPerShare: &dps,
					},
				}, nil
			},
		}
		gw := NewMarketGateway(MarketGatewayOptions{
			Upstream:   up,
			Config:     cfg,
			CNFallback: emFB,
		})
		srv := NewHubServer(gw, cfg)
		addrs, err := srv.Start()
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = srv.Stop(t.Context()) }()
		baseURL := fmt.Sprintf("http://127.0.0.1:%d", addrs[0].Port)

		bad := doAuthGET(t, baseURL+"/v1/stock-detail?symbol=BAD", "secret-detail-token")
		bad.Body.Close()
		if bad.StatusCode != http.StatusBadRequest {
			t.Fatalf("bad symbol = %d, want 400", bad.StatusCode)
		}

		resp := doAuthGET(t, baseURL+"/v1/stock-detail?symbol=600519.SH&lang=zh-CN", "secret-detail-token")
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			t.Fatalf("status = %d, want 200", resp.StatusCode)
		}
		var out NormalizedStockDetail
		readJSONBody(t, resp, &out)
		if out.Symbol != "600519.SH" || out.Market != MarketCN || out.Cached {
			t.Fatalf("unexpected header: %+v", out)
		}
		if len(out.Sources) != 2 || out.Sources[0] != "longbridge" || out.Sources[1] != "eastmoney" {
			t.Fatalf("sources = %v", out.Sources)
		}
		if out.Profile == nil || out.Profile.Industry != "食品饮料-饮料-白酒" || out.Profile.Employees != 34992 {
			t.Fatalf("profile = %+v", out.Profile)
		}
		if out.Dividends == nil || out.Dividends.LatestAmount == nil || *out.Dividends.LatestAmount != 25.6 || out.Dividends.LastExDate != "2026-12-18" {
			t.Fatalf("dividends = %+v", out.Dividends)
		}
		if out.Stats == nil || out.Stats.PayoutRatioTTM == nil || *out.Stats.PayoutRatioTTM < 79 || *out.Stats.PayoutRatioTTM > 81 {
			t.Fatalf("payout ratio = %+v", out.Stats)
		}
		if out.Financials == nil || len(out.Financials.Annual.Income) != 2 || len(out.Financials.Annual.Balance) != 2 || len(out.Financials.Annual.CashFlow) != 2 {
			t.Fatalf("financials = %+v", out.Financials)
		}
		if out.Ratings == nil || out.Ratings.Recommend != "buy" || out.Ratings.StrongBuy != 26 || out.Ratings.Buy != 8 {
			t.Fatalf("ratings = %+v", out.Ratings)
		}
		if out.Earnings == nil || len(out.Earnings.Points) != 3 || out.Earnings.Points[0].Label != "'25" {
			t.Fatalf("earnings = %+v", out.Earnings)
		}

		// Second call returns cached=true.
		resp2 := doAuthGET(t, baseURL+"/v1/stock-detail?symbol=600519.SH&lang=zh-CN", "secret-detail-token")
		var out2 NormalizedStockDetail
		readJSONBody(t, resp2, &out2)
		if !out2.Cached {
			t.Fatalf("expected cached=true on second hit")
		}
	})
}

func TestEastmoneyCNFallbackBankAndPartialFailure(t *testing.T) {
	srv := newMockEastmoneyServer(t, true)
	defer srv.Close()

	fb := &EastmoneyCNFallback{BaseURL: srv.URL, HTTP: srv.Client()}
	detail := NormalizedStockDetail{
		Symbol:  "600036.SH",
		Market:  MarketCN,
		Sources: []string{"longbridge"},
	}
	if err := fb.EnrichCNStockDetail(t.Context(), "600036.SH", "zh-CN", &detail); err != nil {
		t.Fatalf("EnrichCNStockDetail: %v", err)
	}
	if detail.Profile == nil || detail.Profile.CompanyName != "招商银行股份有限公司" {
		t.Fatalf("profile = %+v", detail.Profile)
	}
	if detail.Financials == nil || len(detail.Financials.Annual.Balance) != 2 || *detail.Financials.Annual.Balance[1].Assets != 13070523000000 {
		t.Fatalf("bank balance sheet = %+v", detail.Financials)
	}
	// Mock returns 500 for ProfitForecast when failForecast=true; remaining sections still populate and warning is recorded.
	if len(detail.Warnings) == 0 {
		t.Fatalf("expected partial failure warning, got none")
	}
}

func newMockEastmoneyServer(t *testing.T, bankWithForecastFailure bool) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(r.URL.Path, "/CompanySurvey/"):
			name := "贵州茅台酒股份有限公司"
			ind := "食品饮料-饮料-白酒"
			if bankWithForecastFailure {
				name = "招商银行股份有限公司"
				ind = "金融-银行"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jbzl": []map[string]any{{
					"ORG_NAME":           name,
					"ORG_NAME_EN":        "Company Ltd.",
					"SECURITY_NAME_ABBR": "测试",
					"EM2016":             ind,
					"ORG_WEB":            "www.moutaichina.com",
					"EMP_NUM":            "34992",
					"ADDRESS":            "贵州省仁怀市",
					"ORG_PROFILE":        "公司简介内容",
				}},
				"fxxg": []map[string]any{{
					"FOUND_DATE":   "1999-11-20 00:00:00",
					"LISTING_DATE": "2001-08-27 00:00:00",
				}},
			})
		case strings.Contains(r.URL.Path, "/BonusFinancing/"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"fhyx": []map[string]any{
					{"IMPL_PLAN_PROFILE": "不分配不转增", "EX_DIVIDEND_DATE": nil},
					{"IMPL_PLAN_PROFILE": "10派256元", "EX_DIVIDEND_DATE": "2026-12-18 00:00:00", "PAY_CASH_DATE": "2026-12-18 00:00:00", "EQUITY_RECORD_DATE": "2026-12-17 00:00:00"},
					{"IMPL_PLAN_PROFILE": "10派14.11元", "EX_DIVIDEND_DATE": "2025-06-18 00:00:00", "PAY_CASH_DATE": "2025-06-18 00:00:00"},
				},
			})
		case strings.Contains(r.URL.Path, "/ZYZBAjaxNew"):
			orgType := "通用"
			if bankWithForecastFailure {
				orgType = "银行"
			}
			if r.URL.Query().Get("type") == "1" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"data": []map[string]any{
						{"ORG_TYPE": orgType, "REPORT_DATE": "2025-12-31 00:00:00", "TOTALOPERATEREVE": 172054000000.0, "PARENTNETPROFIT": 82320000000.0, "XSJLL": 50.52, "EPSJB": 65.66},
						{"ORG_TYPE": orgType, "REPORT_DATE": "2024-12-31 00:00:00", "TOTALOPERATEREVE": 174144000000.0, "PARENTNETPROFIT": 86228000000.0, "XSJLL": 52.27, "EPSJB": 68.64},
					},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": []map[string]any{
					{"ORG_TYPE": orgType, "REPORT_DATE": "2026-09-30 00:00:00", "TOTALOPERATEREVE": 41005000000.0, "PARENTNETPROFIT": 19950000000.0, "EPSJB": 15.96},
				},
			})
		case strings.Contains(r.URL.Path, "/zcfzbAjaxNew"):
			if bankWithForecastFailure && r.URL.Query().Get("companyType") != "3" {
				http.Error(w, "wrong companyType", http.StatusBadRequest)
				return
			}
			assets := 303834000000.0
			if bankWithForecastFailure {
				assets = 13070523000000.0
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": []map[string]any{
					{"REPORT_DATE": "2025-12-31 00:00:00", "TOTAL_ASSETS": assets, "TOTAL_LIABILITIES": 49875000000.0},
					{"REPORT_DATE": "2024-12-31 00:00:00", "TOTAL_ASSETS": 298944000000.0, "TOTAL_LIABILITIES": 56933000000.0},
				},
			})
		case strings.Contains(r.URL.Path, "/xjllbAjaxNew"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": []map[string]any{
					{"REPORT_DATE": "2025-12-31 00:00:00", "NETCASH_OPERATE": 61522000000.0, "NETCASH_INVEST": -31641000000.0, "NETCASH_FINANCE": -73427000000.0},
					{"REPORT_DATE": "2024-12-31 00:00:00", "NETCASH_OPERATE": 92463000000.0, "NETCASH_INVEST": -1785000000.0, "NETCASH_FINANCE": -71067000000.0},
				},
			})
		case strings.Contains(r.URL.Path, "/ProfitForecast/"):
			if bankWithForecastFailure {
				http.Error(w, "forecast unavailable", http.StatusInternalServerError)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"pjtj": []map[string]any{
					{"DATE_TYPE": "1月内", "RATING_ORG_NUM": nil},
					{"DATE_TYPE": "2月内", "COMPRE_RATING": "买入", "RATING_ORG_NUM": 34, "RATING_BUY_NUM": 26, "RATING_ADD_NUM": 8},
				},
				"yctj_chart": []map[string]any{
					{"YEAR": 2025, "YEAR_MARK": "A", "EPS": 65.85},
					{"YEAR": 2026, "YEAR_MARK": "E", "EPS": 66.90},
					{"YEAR": 2027, "YEAR_MARK": "E", "EPS": 70.82},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
}

func TestLongbridgeUpstreamStockDetailParsersAndHTTP(t *testing.T) {
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		wrap := func(data any) {
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "message": "success", "data": data})
		}
		switch r.URL.Path {
		case "/v1/content/AAPL.US/topics":
			wrap(map[string]any{"items": []map[string]any{{
				"id": "t1", "title": "Apple discussion", "description": "desc", "url": "https://longbridge.cn/topics/t1", "published_at": "1796500000", "likes_count": 4, "comments_count": 1,
			}}})
		case "/v1/quote/comp-overview":
			wrap(map[string]any{
				"name": "苹果", "company_name": "Apple Inc.", "market": "NasdaqGS", "website": "www.apple.com", "employees": "167000", "founded": "1976", "profile": "Apple designs hardware.", "icon": "https://example.com/aapl.png",
			})
		case "/v1/quote/dividends":
			wrap(map[string]any{"list": []map[string]any{{
				"symbol": "AAPL.US", "desc": "Cash dividend 0.27 USD", "record_date": "11/12/2026", "ex_date": "11/12/2026", "payment_date": "11/16/2026",
			}}})
		case "/v1/quote/institution-rating-latest":
			wrap(map[string]any{
				"evaluate":      map[string]any{"buy": 20, "over": 6, "hold": 12, "under": 3, "sell": 3, "total": 45},
				"target":        map[string]any{"highest_price": "425.0", "lowest_price": "250.0"},
				"industry_name": "电子科技",
			})
		case "/v1/quote/institution-ratings":
			wrap(map[string]any{
				"ccy_symbol": "$", "recommend": "buy", "target": "349.60", "updated_at": "Dec 10, 2026",
				"evaluate": map[string]any{"strong_buy": 20, "buy": 6, "hold": 12, "under": 3, "sell": 3},
			})
		case "/v1/quote/financial-consensus-detail":
			wrap(map[string]any{"list": []map[string]any{
				{"fiscal_year": 2027, "fiscal_period": "1", "period_text": "Q1 2027", "details": []map[string]any{{"key": "eps", "estimate": "2.92", "is_released": false}}},
				{"fiscal_year": 2026, "fiscal_period": "4", "period_text": "Q4 2026", "details": []map[string]any{{"key": "eps", "actual": "2.10", "estimate": "1.98", "is_released": true}}},
				{"fiscal_year": 2026, "fiscal_period": "3", "period_text": "Q3 2026", "details": []map[string]any{{"key": "eps", "actual": "2.02", "estimate": "1.89", "is_released": true}}},
			}})
		case "/v1/quote/company-act":
			future := time.Now().AddDate(0, 0, 52).Format("20060102")
			wrap(map[string]any{"items": []map[string]any{
				{"date": "20200101", "act_type": "Earning Release", "act_desc": "Old"},
				{"date": future, "act_type": "Earning Release", "act_desc": "FY2027 Q1 Earning Release"},
			}})
		case "/v1/quote/financial-reports":
			report := r.URL.Query().Get("report")
			pLabel, year, fp1, fp2 := "FY 2026", 2026, "1790395200", "1758945600"
			pLabel2, year2 := "FY 2025", 2025
			if report == "qf" {
				pLabel, year, pLabel2, year2 = "Q4 2026", 2026, "Q3 2026", 2026
			}
			wrap(map[string]any{
				"report": report,
				"list": map[string]any{
					"IS": map[string]any{"indicators": []map[string]any{
						{"currency": "USD", "accounts": []map[string]any{
							{"field": "OperatingRevenue", "values": []map[string]any{{"year": year, "fp_end": fp1, "period": pLabel, "value": "478834000000"}, {"year": year2, "fp_end": fp2, "period": pLabel2, "value": "416161000000"}}},
							{"field": "NetProfit", "values": []map[string]any{{"year": year, "fp_end": fp1, "period": pLabel, "value": "132175000000"}, {"year": year2, "fp_end": fp2, "period": pLabel2, "value": "112010000000"}}},
							{"field": "NetProfitMarginDf", "values": []map[string]any{{"year": year, "fp_end": fp1, "period": pLabel, "value": "27.6"}, {"year": year2, "fp_end": fp2, "period": pLabel2, "value": "26.9"}}},
						}},
					}},
					"BS": map[string]any{"indicators": []map[string]any{
						{"currency": "USD", "accounts": []map[string]any{
							{"field": "TotalAssets", "values": []map[string]any{{"year": year, "fp_end": fp1, "period": pLabel, "value": "404548000000"}}},
							{"field": "TotalLiability", "values": []map[string]any{{"year": year, "fp_end": fp1, "period": pLabel, "value": "292455000000"}}},
						}},
					}},
					"CF": map[string]any{"indicators": []map[string]any{
						{"currency": "USD", "accounts": []map[string]any{
							{"field": "NetOperateCashFlow", "values": []map[string]any{{"year": year, "fp_end": fp1, "period": pLabel, "value": "145097000000"}}},
							{"field": "NetInvestCashFlow", "values": []map[string]any{{"year": year, "fp_end": fp1, "period": pLabel, "value": "-17280000000"}}},
							{"field": "NetFinanceCashFlow", "values": []map[string]any{{"year": year, "fp_end": fp1, "period": pLabel, "value": "-127446000000"}}},
							{"field": "NetFreeCashFlow", "values": []map[string]any{{"year": year, "fp_end": fp1, "period": pLabel, "value": "105658000000"}}},
						}},
					}},
				},
			})
		case "/v1/quote/option-volume-stats/daily":
			wrap(map[string]any{"stats": []map[string]any{{
				"symbol": "AAPL.US", "timestamp": "1796965200", "total_call_volume": "491354", "total_put_volume": "573758",
				"put_call_volume_ratio": "1.16", "total_call_open_interest": "2956423", "total_put_open_interest": "2705237", "put_call_open_interest_ratio": "0.91",
			}}})
		default:
			http.NotFound(w, r)
		}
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
		cnEarnings: &cnEarningsCalendarCache{},
	}

	d, err := up.StockDetail(t.Context(), "AAPL.US", "zh-CN")
	if err != nil {
		t.Fatalf("StockDetail: %v", err)
	}
	if d.Profile == nil || d.Profile.Industry != "电子科技" || d.Profile.Employees != 167000 {
		t.Fatalf("profile = %+v", d.Profile)
	}
	if d.Dividends == nil || d.Dividends.LastExDate != "2026-11-12" || d.Dividends.LastPayDate != "2026-11-16" || *d.Dividends.LatestAmount != 0.27 {
		t.Fatalf("dividends = %+v", d.Dividends)
	}
	if d.Ratings == nil || d.Ratings.StrongBuy != 20 || d.Ratings.Total != 45 || *d.Ratings.TargetMean != 349.60 {
		t.Fatalf("ratings = %+v", d.Ratings)
	}
	if d.Earnings == nil || len(d.Earnings.Points) != 3 || d.Earnings.Points[0].Label != "Q3 '26" || d.Earnings.Points[2].Released {
		t.Fatalf("earnings = %+v", d.Earnings)
	}
	if d.Stats == nil || d.Stats.NextEarningsDate == "" {
		t.Fatalf("stats next earnings missing: %+v", d.Stats)
	}
	if d.Financials == nil || len(d.Financials.Annual.Income) != 2 || d.Financials.Annual.Income[0].Label != "'25" || d.Financials.Annual.Income[1].Label != "'26" {
		t.Fatalf("financials = %+v", d.Financials)
	}
	if d.Options == nil || d.Options.TotalCallVolume != 491354 || !d.Options.NeedsOPRA {
		t.Fatalf("options = %+v", d.Options)
	}
	if len(d.Topics) != 1 || d.Topics[0].ID != "t1" {
		t.Fatalf("topics = %+v", d.Topics)
	}
}

func TestLiveStockDetailSmoke(t *testing.T) {
	if os.Getenv("LONGBRIDGE_LIVE") != "1" {
		t.Skip("set LONGBRIDGE_LIVE=1 to verify against live Longbridge + Eastmoney")
	}
	home, err := os.UserHomeDir()
	if err != nil {
		t.Fatal(err)
	}
	cfg := DefaultConfig(filepath.Join(home, ".config", "longbridge-hub", "oauth.local.json"))
	if cfg.OAuthClientID == "" {
		cfg.OAuthConfigPath = filepath.Join(home, ".config", "longbridge-hub", "oauth.json")
		cfg.OAuthClientID = ReadSavedOAuthClientID(cfg.OAuthConfigPath)
	}
	if cfg.OAuthClientID == "" {
		t.Skip("no local longbridge-hub oauth clientId found")
	}
	up := NewLongbridgeUpstream(cfg)
	meta := up.Init(t.Context())
	if !meta.Ready {
		t.Fatalf("upstream not ready: %+v", meta)
	}
	defer up.Close()

	gw := NewMarketGateway(MarketGatewayOptions{Upstream: up, Config: cfg})
	defer gw.Close()

	for _, sym := range []string{"AAPL.US", "700.HK", "600519.SH", "600036.SH"} {
		d, cached, err := gw.GetStockDetail(t.Context(), sym, "zh-CN", true, PriorityHigh)
		if err != nil {
			t.Fatalf("%s error: %v", sym, err)
		}
		if cached || d.Profile == nil || d.Stats == nil || d.Financials == nil {
			t.Fatalf("%s incomplete: cached=%v profile=%+v stats=%+v fin=%+v warn=%v", sym, cached, d.Profile, d.Stats, d.Financials, d.Warnings)
		}
		t.Logf("%s sources=%v industry=%q mcap=%v pe=%v annualInc=%d qtrInc=%d div=%v warn=%v",
			sym, d.Sources, d.Profile.Industry, d.Stats.MarketCap, d.Stats.PETTM,
			len(d.Financials.Annual.Income), len(d.Financials.Quarterly.Income), d.Dividends != nil, d.Warnings)
	}
}
