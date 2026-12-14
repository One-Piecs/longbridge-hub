package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	lbcaljs "github.com/longbridge/openapi-go/calendar/jsontypes"
	lbcontentjs "github.com/longbridge/openapi-go/content/jsontypes"
	lbfundjs "github.com/longbridge/openapi-go/fundamental/jsontypes"
	lbhttp "github.com/longbridge/openapi-go/http"
	lbquotejs "github.com/longbridge/openapi-go/quote/jsontypes"
	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
)

const (
	stockDetailSubTimeout = 8 * time.Second
	cnCalendarCacheTTL    = 6 * time.Hour
	maxFinancialPeriods   = 5
	maxTopicsCount        = 6
)

var dividendAmountRe = regexp.MustCompile(`([0-9]+(?:\.[0-9]+)?)\s*([A-Z]{2,5})?`)

// NormalizedStockDetail is the aggregated fundamental and reference payload
// served by GET /v1/stock-detail.
type NormalizedStockDetail struct {
	Symbol     string                `json:"symbol"`
	Market     MarketCode            `json:"market"`
	Language   string                `json:"language"`
	Cached     bool                  `json:"cached"`
	FetchedAt  int64                 `json:"fetchedAt"`
	Sources    []string              `json:"sources"`
	Profile    *StockProfileInfo     `json:"profile,omitempty"`
	Stats      *StockKeyStats        `json:"stats,omitempty"`
	Dividends  *StockDividendInfo    `json:"dividends,omitempty"`
	Earnings   *StockEarningsInfo    `json:"earnings,omitempty"`
	Financials *StockFinancialsInfo  `json:"financials,omitempty"`
	Ratings    *StockAnalystRating   `json:"ratings,omitempty"`
	Options    *StockOptionsSummary  `json:"options,omitempty"`
	Topics     []NormalizedTopicItem `json:"topics,omitempty"`
	Warnings   []string              `json:"warnings,omitempty"`
}

type StockProfileInfo struct {
	Name        string `json:"name,omitempty"`
	CompanyName string `json:"companyName,omitempty"`
	Exchange    string `json:"exchange,omitempty"`
	Currency    string `json:"currency,omitempty"`
	Sector      string `json:"sector,omitempty"`
	Industry    string `json:"industry,omitempty"`
	Website     string `json:"website,omitempty"`
	Employees   int64  `json:"employees,omitempty"`
	Founded     string `json:"founded,omitempty"`
	ListingDate string `json:"listingDate,omitempty"`
	Address     string `json:"address,omitempty"`
	Description string `json:"description,omitempty"`
	IconURL     string `json:"iconUrl,omitempty"`
}

type StockKeyStats struct {
	MarketCap          *float64 `json:"marketCap,omitempty"`
	PETTM              *float64 `json:"peTtm,omitempty"`
	PB                 *float64 `json:"pb,omitempty"`
	EPSTTM             *float64 `json:"epsTtm,omitempty"`
	EPS                *float64 `json:"eps,omitempty"`
	BPS                *float64 `json:"bps,omitempty"`
	DividendYieldTTM   *float64 `json:"dividendYieldTtm,omitempty"`
	DividendPerShare   *float64 `json:"dividendPerShare,omitempty"`
	PayoutRatioTTM     *float64 `json:"payoutRatioTtm,omitempty"`
	TotalShares        int64    `json:"totalShares,omitempty"`
	CirculatingShares  int64    `json:"circulatingShares,omitempty"`
	TurnoverRate       *float64 `json:"turnoverRate,omitempty"`
	VolumeRatio        *float64 `json:"volumeRatio,omitempty"`
	YTDChangeRate      *float64 `json:"ytdChangeRate,omitempty"`
	FiveDayChangeRate  *float64 `json:"fiveDayChangeRate,omitempty"`
	HalfYearChangeRate *float64 `json:"halfYearChangeRate,omitempty"`
	NextEarningsDate   string   `json:"nextEarningsDate,omitempty"`
	NextEarningsDesc   string   `json:"nextEarningsDesc,omitempty"`
}

type StockDividendInfo struct {
	YieldTTM       *float64               `json:"yieldTtm,omitempty"`
	PayoutRatioTTM *float64               `json:"payoutRatioTtm,omitempty"`
	LatestAmount   *float64               `json:"latestAmount,omitempty"`
	Currency       string                 `json:"currency,omitempty"`
	LastExDate     string                 `json:"lastExDate,omitempty"`
	LastPayDate    string                 `json:"lastPayDate,omitempty"`
	History        []StockDividendHistory `json:"history,omitempty"`
}

type StockDividendHistory struct {
	Desc        string   `json:"desc,omitempty"`
	Amount      *float64 `json:"amount,omitempty"`
	Currency    string   `json:"currency,omitempty"`
	ExDate      string   `json:"exDate,omitempty"`
	RecordDate  string   `json:"recordDate,omitempty"`
	PaymentDate string   `json:"paymentDate,omitempty"`
}

type StockEarningsInfo struct {
	NextDate string              `json:"nextDate,omitempty"`
	Period   string              `json:"period,omitempty"`
	Points   []StockEarningsItem `json:"points,omitempty"`
}

type StockEarningsItem struct {
	Label      string   `json:"label"`
	FiscalYear int32    `json:"fiscalYear,omitempty"`
	Actual     *float64 `json:"actual,omitempty"`
	Estimate   *float64 `json:"estimate,omitempty"`
	Released   bool     `json:"released"`
}

type StockFinancialsInfo struct {
	Currency  string                     `json:"currency,omitempty"`
	Annual    StockFinancialStatementSet `json:"annual"`
	Quarterly StockFinancialStatementSet `json:"quarterly"`
}

type StockFinancialStatementSet struct {
	Income   []StockIncomePoint   `json:"income,omitempty"`
	Balance  []StockBalancePoint  `json:"balance,omitempty"`
	CashFlow []StockCashFlowPoint `json:"cashFlow,omitempty"`
}

type StockIncomePoint struct {
	Label     string   `json:"label"`
	Revenue   *float64 `json:"revenue,omitempty"`
	NetIncome *float64 `json:"netIncome,omitempty"`
	NetMargin *float64 `json:"netMargin,omitempty"`
	EPS       *float64 `json:"eps,omitempty"`
}

type StockBalancePoint struct {
	Label       string   `json:"label"`
	Assets      *float64 `json:"assets,omitempty"`
	Liabilities *float64 `json:"liabilities,omitempty"`
	DebtRatio   *float64 `json:"debtRatio,omitempty"`
}

type StockCashFlowPoint struct {
	Label     string   `json:"label"`
	Operating *float64 `json:"operating,omitempty"`
	Investing *float64 `json:"investing,omitempty"`
	Financing *float64 `json:"financing,omitempty"`
	FreeCF    *float64 `json:"freeCf,omitempty"`
}

type StockAnalystRating struct {
	StrongBuy  int32    `json:"strongBuy"`
	Buy        int32    `json:"buy"`
	Hold       int32    `json:"hold"`
	Under      int32    `json:"under"`
	Sell       int32    `json:"sell"`
	Total      int32    `json:"total"`
	Recommend  string   `json:"recommend,omitempty"`
	TargetMean *float64 `json:"targetMean,omitempty"`
	TargetHigh *float64 `json:"targetHigh,omitempty"`
	TargetLow  *float64 `json:"targetLow,omitempty"`
	Currency   string   `json:"currency,omitempty"`
	UpdatedAt  string   `json:"updatedAt,omitempty"`
}

type StockOptionsSummary struct {
	TotalCallVolume       int64                  `json:"totalCallVolume,omitempty"`
	TotalPutVolume        int64                  `json:"totalPutVolume,omitempty"`
	TotalCallOpenInterest int64                  `json:"totalCallOpenInterest,omitempty"`
	TotalPutOpenInterest  int64                  `json:"totalPutOpenInterest,omitempty"`
	PutCallVolumeRatio    *float64               `json:"putCallVolumeRatio,omitempty"`
	PutCallOIRatio        *float64               `json:"putCallOiRatio,omitempty"`
	ByExpiry              []StockOptionExpiryRow `json:"byExpiry,omitempty"`
	NeedsOPRA             bool                   `json:"needsOpra,omitempty"`
}

type StockOptionExpiryRow struct {
	Expiry           string `json:"expiry"`
	CallVolume       int64  `json:"callVolume"`
	PutVolume        int64  `json:"putVolume"`
	CallOpenInterest int64  `json:"callOpenInterest"`
	PutOpenInterest  int64  `json:"putOpenInterest"`
}

type NormalizedTopicItem struct {
	ID            string `json:"id"`
	Title         string `json:"title"`
	Description   string `json:"description,omitempty"`
	URL           string `json:"url"`
	PublishedAt   int64  `json:"publishedAt"`
	CommentsCount int32  `json:"commentsCount,omitempty"`
	LikesCount    int32  `json:"likesCount,omitempty"`
}

// UpstreamStockDetailClient is an optional capability for upstreams serving rich stock fundamentals.
type UpstreamStockDetailClient interface {
	StockDetail(ctx context.Context, symbol, language string) (NormalizedStockDetail, error)
}

// CNFundamentalFallback enriches China A-share stock details when Longbridge OpenAPI omits fundamentals.
type CNFundamentalFallback interface {
	EnrichCNStockDetail(ctx context.Context, symbol, language string, detail *NormalizedStockDetail) error
}

type cnEarningsCalendarCache struct {
	mu      sync.Mutex
	expires time.Time
	events  map[string]cnCalendarEvent
}

type cnCalendarEvent struct {
	date string
	desc string
}

func (u *LongbridgeUpstream) StockDetail(ctx context.Context, symbol, language string) (NormalizedStockDetail, error) {
	u.mu.RLock()
	httpCli := u.httpClient
	hasWS := u.client != nil
	closed := u.closed
	u.mu.RUnlock()
	if closed || httpCli == nil {
		return NormalizedStockDetail{}, NewHubError(503, "UPSTREAM_UNAVAILABLE", "Longbridge upstream HTTP client is not connected")
	}
	market, err := DetectMarket(symbol)
	if err != nil {
		return NormalizedStockDetail{}, err
	}
	lang, err := ParseNewsLanguage(language, u.config.Language)
	if err != nil {
		return NormalizedStockDetail{}, err
	}
	langHdr := lbhttp.WithHeader(http.Header{"Accept-Language": {lang}})
	now := time.Now()
	today := now.Format("2006-01-02")

	var (
		staticInfo   *NormalizedStaticInfo
		calcIdx      *NormalizedCalcIndex
		topics       []NormalizedTopicItem
		company      *lbfundjs.CompanyOverview
		dividends    *lbfundjs.DividendList
		ratingLatest *lbfundjs.InstitutionRatingLatest
		ratingSum    *lbfundjs.InstitutionRatingSummary
		consensus    *lbfundjs.FinancialConsensus
		corpActions  *lbfundjs.CorpActions
		annualRep    *StockFinancialStatementSet
		annualCur    string
		quarterRep   *StockFinancialStatementSet
		quarterCur   string
		optionsSum   *StockOptionsSummary
		cnNextDate   string
		cnNextDesc   string
		warnMu       sync.Mutex
		warnings     []string
	)
	addWarn := func(label string, e error) {
		if e == nil {
			return
		}
		warnMu.Lock()
		warnings = append(warnings, fmt.Sprintf("%s: %v", label, e))
		warnMu.Unlock()
	}

	var wg sync.WaitGroup
	run := func(label string, fn func(context.Context) error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			subCtx, cancel := context.WithTimeout(ctx, stockDetailSubTimeout)
			defer cancel()
			if e := fn(subCtx); e != nil {
				addWarn(label, e)
			}
		}()
	}

	if hasWS {
		run("static", func(c context.Context) error {
			rows, e := u.StaticInfo(c, []string{symbol})
			if e != nil {
				return e
			}
			if len(rows) > 0 {
				staticInfo = &rows[0]
			}
			return nil
		})
		run("calc_index", func(c context.Context) error {
			rows, e := u.CalcIndexes(c, []string{symbol}, []CalcIndexKey{
				CalcTotalMarketValue, CalcPeTtmRatio, CalcPbRatio, CalcDividendRatioTtm,
				CalcTurnoverRate, CalcVolumeRatio, CalcYtdChangeRate, CalcFiveDayChangeRate, CalcHalfYearChangeRate,
			})
			if e != nil {
				return e
			}
			if len(rows) > 0 {
				calcIdx = &rows[0]
			}
			return nil
		})
	}
	run("topics", func(c context.Context) error {
		var resp lbcontentjs.TopicList
		path := fmt.Sprintf("/v1/content/%s/topics", url.PathEscape(symbol))
		if e := httpCli.Get(c, path, url.Values{}, &resp, langHdr); e != nil {
			return e
		}
		topics = parseTopicItems(&resp, maxTopicsCount)
		return nil
	})

	if market == MarketUS || market == MarketHK {
		run("company", func(c context.Context) error {
			var resp lbfundjs.CompanyOverview
			q := url.Values{"symbol": {symbol}}
			if e := httpCli.Get(c, "/v1/quote/comp-overview", q, &resp, langHdr); e != nil {
				return e
			}
			company = &resp
			return nil
		})
		run("dividends", func(c context.Context) error {
			var resp lbfundjs.DividendList
			q := url.Values{"symbol": {symbol}}
			if e := httpCli.Get(c, "/v1/quote/dividends", q, &resp, langHdr); e != nil {
				return e
			}
			dividends = &resp
			return nil
		})
		run("institution_rating_latest", func(c context.Context) error {
			var resp lbfundjs.InstitutionRatingLatest
			q := url.Values{"symbol": {symbol}}
			if e := httpCli.Get(c, "/v1/quote/institution-rating-latest", q, &resp, langHdr); e != nil {
				return e
			}
			ratingLatest = &resp
			return nil
		})
		run("institution_ratings", func(c context.Context) error {
			var resp lbfundjs.InstitutionRatingSummary
			q := url.Values{"symbol": {symbol}}
			if e := httpCli.Get(c, "/v1/quote/institution-ratings", q, &resp, langHdr); e != nil {
				return e
			}
			ratingSum = &resp
			return nil
		})
		run("consensus", func(c context.Context) error {
			var resp lbfundjs.FinancialConsensus
			q := url.Values{"symbol": {symbol}}
			if e := httpCli.Get(c, "/v1/quote/financial-consensus-detail", q, &resp, langHdr); e != nil {
				return e
			}
			consensus = &resp
			return nil
		})
		run("corp_action", func(c context.Context) error {
			var resp lbfundjs.CorpActions
			q := url.Values{"symbol": {symbol}, "req_type": {"1"}, "version": {"3"}}
			if e := httpCli.Get(c, "/v1/quote/company-act", q, &resp, langHdr); e != nil {
				return e
			}
			corpActions = &resp
			return nil
		})
		run("financials_annual", func(c context.Context) error {
			set, cur, e := fetchLongbridgeFinancialSet(c, httpCli, symbol, "af", langHdr)
			if e != nil {
				return e
			}
			annualRep = &set
			annualCur = cur
			return nil
		})
		run("financials_quarterly", func(c context.Context) error {
			set, cur, e := fetchLongbridgeFinancialSet(c, httpCli, symbol, "qf", langHdr)
			if e != nil {
				return e
			}
			quarterRep = &set
			quarterCur = cur
			return nil
		})
	}

	if market == MarketUS {
		run("options", func(c context.Context) error {
			opt, e := u.fetchUSOptionSummary(c, httpCli, symbol, now)
			if e != nil {
				return e
			}
			optionsSum = opt
			return nil
		})
	}

	if market == MarketCN {
		run("cn_calendar", func(c context.Context) error {
			dt, desc, e := u.lookupCNNextEarnings(c, httpCli, symbol, now)
			if e != nil {
				return e
			}
			cnNextDate = dt
			cnNextDesc = desc
			return nil
		})
	}

	wg.Wait()

	out := NormalizedStockDetail{
		Symbol:    symbol,
		Market:    market,
		Language:  lang,
		FetchedAt: now.Unix(),
		Sources:   []string{"longbridge"},
		Topics:    topics,
		Warnings:  warnings,
	}

	profile := &StockProfileInfo{}
	stats := &StockKeyStats{}
	hasProfile := false
	hasStats := false

	if staticInfo != nil {
		profile.Name = pickLocalizedName(lang, staticInfo.NameCn, staticInfo.NameHk, staticInfo.NameEn)
		profile.Exchange = strings.TrimSpace(staticInfo.Exchange)
		profile.Currency = strings.TrimSpace(staticInfo.Currency)
		hasProfile = true

		stats.TotalShares = staticInfo.TotalShares
		stats.CirculatingShares = staticInfo.CirculatingShares
		stats.EPS = cloneOptFloat(staticInfo.Eps)
		stats.EPSTTM = cloneOptFloat(staticInfo.EpsTtm)
		stats.BPS = cloneOptFloat(staticInfo.Bps)
		stats.DividendPerShare = cloneOptFloat(staticInfo.DividendYield)
		hasStats = true
	}

	if calcIdx != nil {
		stats.MarketCap = cloneOptFloat(calcIdx.TotalMarketValue)
		stats.PETTM = cloneOptFloat(calcIdx.PeTtmRatio)
		stats.PB = cloneOptFloat(calcIdx.PbRatio)
		stats.DividendYieldTTM = cloneOptFloat(calcIdx.DividendRatioTtm)
		stats.TurnoverRate = cloneOptFloat(calcIdx.TurnoverRate)
		stats.VolumeRatio = cloneOptFloat(calcIdx.VolumeRatio)
		stats.YTDChangeRate = cloneOptFloat(calcIdx.YtdChangeRate)
		stats.FiveDayChangeRate = cloneOptFloat(calcIdx.FiveDayChangeRate)
		stats.HalfYearChangeRate = cloneOptFloat(calcIdx.HalfYearChangeRate)
		hasStats = true
	}

	if company != nil && (company.Name != "" || company.CompanyName != "" || company.Profile != "" || company.Website != "") {
		if profile.Name == "" {
			profile.Name = strings.TrimSpace(company.Name)
		}
		profile.CompanyName = strings.TrimSpace(company.CompanyName)
		if profile.Exchange == "" {
			profile.Exchange = strings.TrimSpace(company.Market)
		}
		profile.Website = strings.TrimSpace(company.Website)
		if emp, convErr := strconv.ParseInt(strings.TrimSpace(company.Employees), 10, 64); convErr == nil && emp > 0 {
			profile.Employees = emp
		}
		profile.Founded = strings.TrimSpace(company.Founded)
		profile.ListingDate = normalizeDetailDate(company.ListingDate)
		profile.Address = strings.TrimSpace(company.Address)
		if profile.Address == "" {
			profile.Address = strings.TrimSpace(company.OfficeAddress)
		}
		profile.Description = strings.TrimSpace(company.Profile)
		profile.IconURL = strings.TrimSpace(company.Icon)
		hasProfile = true
	}

	if ratingLatest != nil && strings.TrimSpace(ratingLatest.IndustryName) != "" {
		profile.Industry = strings.TrimSpace(ratingLatest.IndustryName)
		hasProfile = true
	}

	if rating := buildStockAnalystRating(ratingLatest, ratingSum); rating != nil {
		if rating.Currency == "" && profile.Currency != "" {
			rating.Currency = profile.Currency
		}
		out.Ratings = rating
	}

	if nextDt, nextDesc := findNextEarningsCorpAction(corpActions, today); nextDt != "" {
		stats.NextEarningsDate = nextDt
		stats.NextEarningsDesc = nextDesc
		hasStats = true
	} else if cnNextDate != "" {
		stats.NextEarningsDate = cnNextDate
		stats.NextEarningsDesc = cnNextDesc
		hasStats = true
	}

	if stats.DividendPerShare != nil && stats.EPSTTM != nil && *stats.EPSTTM > 0 && *stats.DividendPerShare >= 0 {
		ratio := (*stats.DividendPerShare / *stats.EPSTTM) * 100
		if !math.IsNaN(ratio) && !math.IsInf(ratio, 0) {
			stats.PayoutRatioTTM = &ratio
		}
	}

	if div := buildStockDividendInfo(dividends, stats); div != nil {
		out.Dividends = div
	}

	if earn := parseLongbridgeConsensusEarnings(consensus, stats.NextEarningsDate); earn != nil {
		out.Earnings = earn
	}

	if annualRep != nil || quarterRep != nil {
		fin := &StockFinancialsInfo{
			Currency: cmpNonEmpty(annualCur, quarterCur, profile.Currency),
		}
		if annualRep != nil {
			fin.Annual = *annualRep
		}
		if quarterRep != nil {
			fin.Quarterly = *quarterRep
		}
		if len(fin.Annual.Income) > 0 || len(fin.Annual.Balance) > 0 || len(fin.Annual.CashFlow) > 0 ||
			len(fin.Quarterly.Income) > 0 || len(fin.Quarterly.Balance) > 0 || len(fin.Quarterly.CashFlow) > 0 {
			out.Financials = fin
		}
	}

	if optionsSum != nil {
		out.Options = optionsSum
	}
	if hasProfile {
		out.Profile = profile
	}
	if hasStats {
		out.Stats = stats
	}
	return out, nil
}

func (u *LongbridgeUpstream) fetchUSOptionSummary(ctx context.Context, httpCli *lbhttp.Client, symbol string, now time.Time) (*StockOptionsSummary, error) {
	q := url.Values{
		"symbol": {symbol},
		"start":  {now.AddDate(0, 0, -14).Format("2006-01-02")},
		"end":    {now.Format("2006-01-02")},
	}
	var daily lbquotejs.OptionVolumeDaily
	if err := httpCli.Get(ctx, "/v1/quote/option-volume-stats/daily", q, &daily); err == nil && len(daily.Stats) > 0 {
		best := daily.Stats[0]
		bestTS, _ := strconv.ParseInt(best.Timestamp, 10, 64)
		for _, s := range daily.Stats[1:] {
			if s == nil {
				continue
			}
			ts, _ := strconv.ParseInt(s.Timestamp, 10, 64)
			if ts > bestTS {
				best = s
				bestTS = ts
			}
		}
		if best != nil {
			sum := &StockOptionsSummary{
				TotalCallVolume:       parseInt64Zero(best.TotalCallVolume),
				TotalPutVolume:        parseInt64Zero(best.TotalPutVolume),
				TotalCallOpenInterest: parseInt64Zero(best.TotalCallOpenInterest),
				TotalPutOpenInterest:  parseInt64Zero(best.TotalPutOpenInterest),
				PutCallVolumeRatio:    parseOptFloat(best.PutCallVolumeRatio),
				PutCallOIRatio:        parseOptFloat(best.PutCallOpenInterestRatio),
			}
			u.tryAttachOPRAExpiries(ctx, httpCli, symbol, sum)
			return sum, nil
		}
	}

	var stats lbquotejs.OptionVolumeStats
	if err := httpCli.Get(ctx, "/v1/quote/option-volume-stats", url.Values{"symbol": {symbol}}, &stats); err != nil {
		return nil, err
	}
	cVol := parseInt64Zero(stats.CallVolume)
	pVol := parseInt64Zero(stats.PutVolume)
	sum := &StockOptionsSummary{
		TotalCallVolume: cVol,
		TotalPutVolume:  pVol,
	}
	if cVol > 0 {
		r := float64(pVol) / float64(cVol)
		sum.PutCallVolumeRatio = &r
	}
	u.tryAttachOPRAExpiries(ctx, httpCli, symbol, sum)
	return sum, nil
}

func (u *LongbridgeUpstream) tryAttachOPRAExpiries(ctx context.Context, httpCli *lbhttp.Client, symbol string, sum *StockOptionsSummary) {
	if sum == nil {
		return
	}
	meta, err := u.Meta(ctx)
	if err != nil || !hasOPRAPackage(meta.Packages) {
		sum.NeedsOPRA = true
		return
	}
	var dateResp quotev1.OptionChainDateListResponse
	if err := u.wsDo(ctx, quotev1.Command_QueryOptionChainDate, &quotev1.SecurityRequest{Symbol: symbol}, &dateResp); err != nil {
		sum.NeedsOPRA = true
		return
	}
	expiries := dateResp.GetExpiryDate()
	if len(expiries) == 0 {
		return
	}
	if len(expiries) > 6 {
		expiries = expiries[:6]
	}

	type expiryAcc struct {
		expiry   string
		symbols  []string
		dirBySym map[string]string
	}
	var groups []expiryAcc
	var allContractSyms []string
	for _, exp := range expiries {
		normExp := normalizeDetailDate(exp)
		rawExp := strings.ReplaceAll(normExp, "-", "")
		if rawExp == "" {
			continue
		}
		var list lbquotejs.OptionChainContractList
		body := struct {
			Symbol       string `json:"symbol"`
			ExpiryDate   string `json:"expiry_date"`
			StandardOnly bool   `json:"standard_only,omitempty"`
		}{Symbol: symbol, ExpiryDate: rawExp, StandardOnly: true}
		if err := httpCli.Post(ctx, "/v1/quote/options/strikes", body, &list); err != nil || len(list.List) == 0 {
			continue
		}
		acc := expiryAcc{expiry: normExp, dirBySym: make(map[string]string, len(list.List))}
		for _, c := range list.List {
			if c == nil || c.Symbol == "" {
				continue
			}
			acc.symbols = append(acc.symbols, c.Symbol)
			acc.dirBySym[c.Symbol] = strings.ToUpper(strings.TrimSpace(c.Direction))
			allContractSyms = append(allContractSyms, c.Symbol)
		}
		if len(acc.symbols) > 0 {
			groups = append(groups, acc)
		}
	}
	if len(allContractSyms) == 0 {
		return
	}
	quotesBySym := make(map[string]*quotev1.OptionQuote, len(allContractSyms))
	for i := 0; i < len(allContractSyms); i += 200 {
		end := min(i+200, len(allContractSyms))
		var resp quotev1.OptionQuoteResponse
		if err := u.wsDo(ctx, quotev1.Command_QueryOptionQuote, &quotev1.MultiSecurityRequest{Symbol: allContractSyms[i:end]}, &resp); err != nil {
			sum.NeedsOPRA = true
			return
		}
		for _, q := range resp.GetSecuQuote() {
			if q != nil {
				quotesBySym[q.GetSymbol()] = q
			}
		}
	}
	for _, grp := range groups {
		row := StockOptionExpiryRow{Expiry: grp.expiry}
		for _, sym := range grp.symbols {
			q := quotesBySym[sym]
			if q == nil {
				continue
			}
			var oi int64
			if q.GetOptionExtend() != nil {
				oi = q.GetOptionExtend().GetOpenInterest()
			}
			switch grp.dirBySym[sym] {
			case "C":
				row.CallVolume += q.GetVolume()
				row.CallOpenInterest += oi
			case "P":
				row.PutVolume += q.GetVolume()
				row.PutOpenInterest += oi
			}
		}
		sum.ByExpiry = append(sum.ByExpiry, row)
	}
}

func hasOPRAPackage(pkgs []UpstreamPackageInfo) bool {
	for _, p := range pkgs {
		k := strings.ToLower(p.Key + " " + p.Name)
		if strings.Contains(k, "opra") || strings.Contains(k, "option") {
			return true
		}
	}
	return false
}

func (u *LongbridgeUpstream) lookupCNNextEarnings(ctx context.Context, httpCli *lbhttp.Client, symbol string, now time.Time) (string, string, error) {
	if u.cnEarnings == nil {
		return "", "", nil
	}
	today := now.Format("2006-01-02")
	u.cnEarnings.mu.Lock()
	if now.Before(u.cnEarnings.expires) && u.cnEarnings.events != nil {
		ev, ok := u.cnEarnings.events[symbol]
		u.cnEarnings.mu.Unlock()
		if ok && ev.date >= today {
			return ev.date, ev.desc, nil
		}
		return "", "", nil
	}
	u.cnEarnings.mu.Unlock()

	events := make(map[string]cnCalendarEvent)
	start := today
	end := now.AddDate(0, 4, 0).Format("2006-01-02")
	for page := 0; page < 5 && start != ""; page++ {
		params := url.Values{
			"date":      {start},
			"date_end":  {end},
			"types[]":   {"report"},
			"markets[]": {"CN"},
			"count":     {"200"},
		}
		var raw lbcaljs.CalendarEventsResponse
		if err := httpCli.Get(ctx, "/v1/quote/finance_calendar", params, &raw); err != nil {
			return "", "", err
		}
		for _, grp := range raw.List {
			for _, info := range grp.Infos {
				dt := normalizeDetailDate(info.Date)
				if dt == "" {
					dt = normalizeDetailDate(grp.Date)
				}
				if info.Symbol == "" || dt < today {
					continue
				}
				if prev, ok := events[info.Symbol]; !ok || dt < prev.date {
					events[info.Symbol] = cnCalendarEvent{date: dt, desc: strings.TrimSpace(info.Content)}
				}
			}
		}
		if raw.NextDate == "" || raw.NextDate == start {
			break
		}
		start = raw.NextDate
	}

	u.cnEarnings.mu.Lock()
	u.cnEarnings.events = events
	u.cnEarnings.expires = now.Add(cnCalendarCacheTTL)
	u.cnEarnings.mu.Unlock()

	if ev, ok := events[symbol]; ok && ev.date >= today {
		return ev.date, ev.desc, nil
	}
	return "", "", nil
}

type rawFinancialSection struct {
	Indicators []rawFinancialIndicator `json:"indicators"`
}

type rawFinancialIndicator struct {
	Title    string                `json:"title"`
	Currency string                `json:"currency"`
	Accounts []rawFinancialAccount `json:"accounts"`
}

type rawFinancialAccount struct {
	Name   string              `json:"name"`
	Field  string              `json:"field"`
	Values []rawFinancialValue `json:"values"`
}

type rawFinancialValue struct {
	Year   int32  `json:"year"`
	FpEnd  string `json:"fp_end"`
	Period string `json:"period"`
	Value  string `json:"value"`
}

func fetchLongbridgeFinancialSet(ctx context.Context, httpCli *lbhttp.Client, symbol, report string, opt lbhttp.RequestOption) (StockFinancialStatementSet, string, error) {
	var resp lbfundjs.FinancialReports
	q := url.Values{"symbol": {symbol}, "kind": {"ALL"}, "report": {report}}
	if err := httpCli.Get(ctx, "/v1/quote/financial-reports", q, &resp, opt); err != nil {
		return StockFinancialStatementSet{}, "", err
	}
	return parseLongbridgeFinancialReports(resp.List, report)
}

func parseLongbridgeFinancialReports(rawList json.RawMessage, report string) (StockFinancialStatementSet, string, error) {
	trimmed := bytes.TrimSpace(rawList)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return StockFinancialStatementSet{}, "", nil
	}
	var sections map[string]rawFinancialSection
	if err := json.Unmarshal(trimmed, &sections); err != nil {
		return StockFinancialStatementSet{}, "", err
	}
	var out StockFinancialStatementSet
	currency := ""

	type finBucket struct {
		key    int64
		label  string
		values map[string]float64
	}
	collect := func(sec rawFinancialSection) []finBucket {
		byKey := make(map[int64]*finBucket)
		for _, ind := range sec.Indicators {
			if currency == "" && strings.TrimSpace(ind.Currency) != "" {
				currency = strings.TrimSpace(ind.Currency)
			}
			for _, acc := range ind.Accounts {
				for _, v := range acc.Values {
					val := parseOptFloat(v.Value)
					if val == nil {
						continue
					}
					sortKey := parseInt64Zero(v.FpEnd)
					if sortKey == 0 {
						sortKey = int64(v.Year)*100 + int64(parseFiscalQuarterNum(v.Period))
					}
					if sortKey == 0 {
						continue
					}
					b, ok := byKey[sortKey]
					if !ok {
						b = &finBucket{
							key:    sortKey,
							label:  compactFinancialPeriodLabel(v.Year, v.Period, report),
							values: make(map[string]float64),
						}
						byKey[sortKey] = b
					}
					b.values[acc.Field] = *val
				}
			}
		}
		list := make([]finBucket, 0, len(byKey))
		for _, b := range byKey {
			list = append(list, *b)
		}
		sort.Slice(list, func(i, j int) bool { return list[i].key < list[j].key })
		if len(list) > maxFinancialPeriods {
			list = list[len(list)-maxFinancialPeriods:]
		}
		return list
	}

	if isSec, ok := sections["IS"]; ok {
		for _, b := range collect(isSec) {
			pt := StockIncomePoint{
				Label:     b.label,
				Revenue:   mapFloatPtr(b.values, "OperatingRevenue"),
				NetIncome: mapFloatPtr(b.values, "NetProfit"),
				NetMargin: mapFloatPtr(b.values, "NetProfitMarginDf"),
				EPS:       mapFloatPtr(b.values, "EPS"),
			}
			if pt.NetMargin == nil && pt.Revenue != nil && *pt.Revenue > 0 && pt.NetIncome != nil {
				m := (*pt.NetIncome / *pt.Revenue) * 100
				pt.NetMargin = &m
			}
			if pt.Revenue != nil || pt.NetIncome != nil {
				out.Income = append(out.Income, pt)
			}
		}
	}
	if bsSec, ok := sections["BS"]; ok {
		for _, b := range collect(bsSec) {
			pt := StockBalancePoint{
				Label:       b.label,
				Assets:      mapFloatPtr(b.values, "TotalAssets"),
				Liabilities: mapFloatPtr(b.values, "TotalLiability"),
			}
			if pt.Assets != nil && *pt.Assets > 0 && pt.Liabilities != nil {
				ratio := (*pt.Liabilities / *pt.Assets) * 100
				pt.DebtRatio = &ratio
			}
			if pt.Assets != nil || pt.Liabilities != nil {
				out.Balance = append(out.Balance, pt)
			}
		}
	}
	if cfSec, ok := sections["CF"]; ok {
		for _, b := range collect(cfSec) {
			pt := StockCashFlowPoint{
				Label:     b.label,
				Operating: mapFloatPtr(b.values, "NetOperateCashFlow"),
				Investing: mapFloatPtr(b.values, "NetInvestCashFlow"),
				Financing: mapFloatPtr(b.values, "NetFinanceCashFlow"),
				FreeCF:    mapFloatPtr(b.values, "NetFreeCashFlow"),
			}
			if pt.Operating != nil || pt.Investing != nil || pt.Financing != nil || pt.FreeCF != nil {
				out.CashFlow = append(out.CashFlow, pt)
			}
		}
	}
	return out, currency, nil
}

func parseLongbridgeConsensusEarnings(c *lbfundjs.FinancialConsensus, nextDate string) *StockEarningsInfo {
	if c == nil || len(c.List) == 0 {
		return nil
	}
	type itemSort struct {
		sortKey int64
		item    StockEarningsItem
	}
	var all []itemSort
	for _, r := range c.List {
		var epsDet *lbfundjs.ConsensusDetail
		for i := range r.Details {
			d := &r.Details[i]
			if d.Key == "eps" {
				epsDet = d
				break
			}
			if d.Key == "normalized_eps" && epsDet == nil {
				epsDet = d
			}
		}
		if epsDet == nil {
			continue
		}
		actual := parseOptFloat(epsDet.Actual)
		estimate := parseOptFloat(epsDet.Estimate)
		if actual == nil && estimate == nil {
			continue
		}
		qNum := parseFiscalQuarterNum(r.FiscalPeriod)
		if qNum == 0 {
			qNum = parseFiscalQuarterNum(r.PeriodText)
		}
		label := compactQuarterLabel(r.FiscalYear, qNum, r.PeriodText)
		all = append(all, itemSort{
			sortKey: int64(r.FiscalYear)*10 + int64(qNum),
			item: StockEarningsItem{
				Label:      label,
				FiscalYear: r.FiscalYear,
				Actual:     actual,
				Estimate:   estimate,
				Released:   epsDet.IsReleased && actual != nil,
			},
		})
	}
	if len(all) == 0 {
		return nil
	}
	sort.Slice(all, func(i, j int) bool { return all[i].sortKey < all[j].sortKey })

	var released, upcoming []StockEarningsItem
	for _, row := range all {
		if row.item.Released {
			released = append(released, row.item)
		} else {
			upcoming = append(upcoming, row.item)
		}
	}
	if len(released) > 4 {
		released = released[len(released)-4:]
	}
	if len(upcoming) > 1 {
		upcoming = upcoming[:1]
	}
	points := append(released, upcoming...)
	if len(points) == 0 {
		return nil
	}
	return &StockEarningsInfo{
		NextDate: nextDate,
		Period:   "quarterly",
		Points:   points,
	}
}

func buildStockAnalystRating(latest *lbfundjs.InstitutionRatingLatest, sum *lbfundjs.InstitutionRatingSummary) *StockAnalystRating {
	if latest == nil && sum == nil {
		return nil
	}
	r := &StockAnalystRating{}
	if sum != nil {
		r.StrongBuy = sum.Evaluate.StrongBuy
		r.Buy = sum.Evaluate.Buy
		r.Hold = sum.Evaluate.Hold
		r.Under = sum.Evaluate.Under
		r.Sell = sum.Evaluate.Sell
		r.Recommend = normalizeRecommend(sum.Recommend)
		r.TargetMean = parseOptFloat(sum.Target)
		r.Currency = normalizeCurrencySymbol(sum.CcySymbol)
		r.UpdatedAt = strings.TrimSpace(sum.UpdatedAt)
	}
	if latest != nil {
		if r.Total == 0 {
			r.Total = latest.Evaluate.Total
		}
		if r.StrongBuy == 0 && r.Buy == 0 && r.Hold == 0 && r.Under == 0 && r.Sell == 0 {
			r.StrongBuy = latest.Evaluate.Buy
			r.Buy = latest.Evaluate.Over
			r.Hold = latest.Evaluate.Hold
			r.Under = latest.Evaluate.Under
			r.Sell = latest.Evaluate.Sell
		}
		r.TargetHigh = parseOptFloat(latest.Target.HighestPrice)
		r.TargetLow = parseOptFloat(latest.Target.LowestPrice)
	}
	if r.Total == 0 {
		r.Total = r.StrongBuy + r.Buy + r.Hold + r.Under + r.Sell
	}
	if r.Total == 0 && r.TargetMean == nil && r.Recommend == "" {
		return nil
	}
	if r.Recommend == "" {
		r.Recommend = deriveRecommendFromCounts(r.StrongBuy, r.Buy, r.Hold, r.Under, r.Sell)
	}
	return r
}

func buildStockDividendInfo(div *lbfundjs.DividendList, stats *StockKeyStats) *StockDividendInfo {
	out := &StockDividendInfo{}
	hasAny := false
	if stats != nil {
		if stats.DividendYieldTTM != nil {
			out.YieldTTM = cloneOptFloat(stats.DividendYieldTTM)
			hasAny = true
		}
		if stats.PayoutRatioTTM != nil {
			out.PayoutRatioTTM = cloneOptFloat(stats.PayoutRatioTTM)
			hasAny = true
		}
	}
	if div != nil && len(div.List) > 0 {
		for _, it := range div.List {
			exDate := normalizeDetailDate(it.ExDate)
			payDate := normalizeDetailDate(it.PaymentDate)
			recDate := normalizeDetailDate(it.RecordDate)
			amt, cur := parseDividendDesc(it.Desc)
			item := StockDividendHistory{
				Desc:        strings.TrimSpace(strings.ReplaceAll(it.Desc, "\n", " ")),
				Amount:      amt,
				Currency:    cur,
				ExDate:      exDate,
				RecordDate:  recDate,
				PaymentDate: payDate,
			}
			out.History = append(out.History, item)
			if len(out.History) >= 6 {
				break
			}
		}
		if len(out.History) > 0 {
			first := out.History[0]
			out.LatestAmount = cloneOptFloat(first.Amount)
			out.Currency = first.Currency
			out.LastExDate = first.ExDate
			out.LastPayDate = first.PaymentDate
			hasAny = true
		}
	}
	if !hasAny {
		return nil
	}
	return out
}

func findNextEarningsCorpAction(actions *lbfundjs.CorpActions, today string) (string, string) {
	if actions == nil || len(actions.Items) == 0 {
		return "", ""
	}
	bestDate := ""
	bestDesc := ""
	for _, it := range actions.Items {
		if !strings.Contains(strings.ToLower(it.ActType+" "+it.DateType+" "+it.ActDesc), "earning") {
			continue
		}
		dt := normalizeDetailDate(it.Date)
		if dt == "" || dt < today {
			continue
		}
		if bestDate == "" || dt < bestDate {
			bestDate = dt
			bestDesc = strings.TrimSpace(it.ActDesc)
		}
	}
	return bestDate, bestDesc
}

func parseTopicItems(resp *lbcontentjs.TopicList, limit int) []NormalizedTopicItem {
	if resp == nil || len(resp.Items) == 0 {
		return nil
	}
	out := make([]NormalizedTopicItem, 0, min(len(resp.Items), limit))
	for _, it := range resp.Items {
		if it == nil {
			continue
		}
		out = append(out, NormalizedTopicItem{
			ID:            it.Id,
			Title:         strings.TrimSpace(it.Title),
			Description:   strings.TrimSpace(it.Description),
			URL:           strings.TrimSpace(it.Url),
			PublishedAt:   it.PublishedAt,
			CommentsCount: it.CommentsCount,
			LikesCount:    it.LikesCount,
		})
		if len(out) >= limit {
			break
		}
	}
	return out
}

func parseDividendDesc(desc string) (*float64, string) {
	cleaned := strings.ReplaceAll(desc, "\n", " ")
	m := dividendAmountRe.FindStringSubmatch(cleaned)
	if len(m) < 2 {
		return nil, ""
	}
	return parseOptFloat(m[1]), strings.TrimSpace(m[2])
}

func normalizeDetailDate(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" || s == "0" {
		return ""
	}
	if idx := strings.IndexByte(s, ' '); idx > 0 {
		s = s[:idx]
	}
	if idx := strings.IndexByte(s, 'T'); idx > 0 {
		s = s[:idx]
	}
	for _, layout := range []string{"2006-01-02", "20060102", "01/02/2006", "2006/01/02", "2006.01.02"} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.Format("2006-01-02")
		}
	}
	return ""
}

func parseFiscalQuarterNum(s string) int {
	upper := strings.ToUpper(strings.TrimSpace(s))
	switch {
	case strings.Contains(upper, "Q1") || upper == "1":
		return 1
	case strings.Contains(upper, "Q2") || upper == "2":
		return 2
	case strings.Contains(upper, "Q3") || upper == "3":
		return 3
	case strings.Contains(upper, "Q4") || upper == "4":
		return 4
	default:
		return 0
	}
}

func compactFinancialPeriodLabel(year int32, period, report string) string {
	if report == "af" || strings.HasPrefix(strings.ToUpper(strings.TrimSpace(period)), "FY") {
		if year >= 2000 {
			return fmt.Sprintf("'%02d", year%100)
		}
		if year > 0 {
			return strconv.Itoa(int(year))
		}
	}
	qNum := parseFiscalQuarterNum(period)
	if qNum > 0 && year >= 2000 {
		return fmt.Sprintf("Q%d '%02d", qNum, year%100)
	}
	if strings.TrimSpace(period) != "" {
		return strings.TrimSpace(period)
	}
	return strconv.Itoa(int(year))
}

func compactQuarterLabel(year int32, qNum int, raw string) string {
	if qNum >= 1 && qNum <= 4 && year >= 2000 {
		return fmt.Sprintf("Q%d '%02d", qNum, year%100)
	}
	return strings.TrimSpace(raw)
}

func normalizeRecommend(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	switch s {
	case "strong_buy", "strongbuy":
		return "strong_buy"
	case "buy", "overweight", "outperform":
		return "buy"
	case "hold", "neutral":
		return "hold"
	case "under", "underperform", "underweight":
		return "underperform"
	case "sell", "strong_sell":
		return "sell"
	default:
		return s
	}
}

func deriveRecommendFromCounts(strongBuy, buy, hold, under, sell int32) string {
	total := strongBuy + buy + hold + under + sell
	if total == 0 {
		return ""
	}
	score := float64(strongBuy*2+buy-under-sell*2) / float64(total)
	switch {
	case score >= 1.2:
		return "strong_buy"
	case score >= 0.4:
		return "buy"
	case score <= -1.0:
		return "sell"
	case score <= -0.3:
		return "underperform"
	default:
		return "hold"
	}
}

func normalizeCurrencySymbol(raw string) string {
	switch strings.TrimSpace(raw) {
	case "$":
		return "USD"
	case "HK$":
		return "HKD"
	case "¥", "￥":
		return "CNY"
	default:
		return strings.TrimSpace(raw)
	}
}

func pickLocalizedName(lang, cn, hk, en string) string {
	switch lang {
	case "en":
		return cmpNonEmpty(en, cn, hk)
	case "zh-HK":
		return cmpNonEmpty(hk, cn, en)
	default:
		return cmpNonEmpty(cn, hk, en)
	}
}

func cmpNonEmpty(values ...string) string {
	for _, v := range values {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}

func mapFloatPtr(m map[string]float64, key string) *float64 {
	v, ok := m[key]
	if !ok || math.IsNaN(v) || math.IsInf(v, 0) {
		return nil
	}
	return &v
}

func cloneOptFloat(p *float64) *float64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func parseInt64Zero(s string) int64 {
	n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if err != nil {
		return 0
	}
	return n
}

func cloneStockDetail(in NormalizedStockDetail) NormalizedStockDetail {
	out := in
	out.Sources = slices.Clone(in.Sources)
	out.Topics = slices.Clone(in.Topics)
	out.Warnings = slices.Clone(in.Warnings)
	if in.Profile != nil {
		p := *in.Profile
		out.Profile = &p
	}
	if in.Stats != nil {
		s := *in.Stats
		s.MarketCap = cloneOptFloat(s.MarketCap)
		s.PETTM = cloneOptFloat(s.PETTM)
		s.PB = cloneOptFloat(s.PB)
		s.EPSTTM = cloneOptFloat(s.EPSTTM)
		s.EPS = cloneOptFloat(s.EPS)
		s.BPS = cloneOptFloat(s.BPS)
		s.DividendYieldTTM = cloneOptFloat(s.DividendYieldTTM)
		s.DividendPerShare = cloneOptFloat(s.DividendPerShare)
		s.PayoutRatioTTM = cloneOptFloat(s.PayoutRatioTTM)
		s.TurnoverRate = cloneOptFloat(s.TurnoverRate)
		s.VolumeRatio = cloneOptFloat(s.VolumeRatio)
		s.YTDChangeRate = cloneOptFloat(s.YTDChangeRate)
		s.FiveDayChangeRate = cloneOptFloat(s.FiveDayChangeRate)
		s.HalfYearChangeRate = cloneOptFloat(s.HalfYearChangeRate)
		out.Stats = &s
	}
	if in.Dividends != nil {
		d := *in.Dividends
		d.YieldTTM = cloneOptFloat(d.YieldTTM)
		d.PayoutRatioTTM = cloneOptFloat(d.PayoutRatioTTM)
		d.LatestAmount = cloneOptFloat(d.LatestAmount)
		d.History = slices.Clone(d.History)
		out.Dividends = &d
	}
	if in.Earnings != nil {
		e := *in.Earnings
		e.Points = slices.Clone(e.Points)
		out.Earnings = &e
	}
	if in.Financials != nil {
		f := *in.Financials
		f.Annual.Income = slices.Clone(f.Annual.Income)
		f.Annual.Balance = slices.Clone(f.Annual.Balance)
		f.Annual.CashFlow = slices.Clone(f.Annual.CashFlow)
		f.Quarterly.Income = slices.Clone(f.Quarterly.Income)
		f.Quarterly.Balance = slices.Clone(f.Quarterly.Balance)
		f.Quarterly.CashFlow = slices.Clone(f.Quarterly.CashFlow)
		out.Financials = &f
	}
	if in.Ratings != nil {
		r := *in.Ratings
		r.TargetMean = cloneOptFloat(r.TargetMean)
		r.TargetHigh = cloneOptFloat(r.TargetHigh)
		r.TargetLow = cloneOptFloat(r.TargetLow)
		out.Ratings = &r
	}
	if in.Options != nil {
		o := *in.Options
		o.PutCallVolumeRatio = cloneOptFloat(o.PutCallVolumeRatio)
		o.PutCallOIRatio = cloneOptFloat(o.PutCallOIRatio)
		o.ByExpiry = slices.Clone(o.ByExpiry)
		out.Options = &o
	}
	return out
}
