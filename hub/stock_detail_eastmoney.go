package hub

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const defaultEastmoneyF10Base = "https://emweb.securities.eastmoney.com"

var cnBonusPlanRe = regexp.MustCompile(`(?:([0-9]+(?:\.[0-9]+)?)\s*(?:股)?\s*)?派\s*([0-9]+(?:\.[0-9]+)?)\s*元`)

// EastmoneyCNFallback enriches CN (A-share) stock fundamentals using public Eastmoney F10 endpoints.
type EastmoneyCNFallback struct {
	BaseURL string
	HTTP    *http.Client
}

func NewEastmoneyCNFallback(httpCli *http.Client) *EastmoneyCNFallback {
	if httpCli == nil {
		httpCli = &http.Client{Timeout: 10 * time.Second}
	}
	return &EastmoneyCNFallback{
		BaseURL: defaultEastmoneyF10Base,
		HTTP:    httpCli,
	}
}

func eastmoneyCNCode(symbol string) (string, bool) {
	norm, err := NormalizeSymbol(symbol)
	if err != nil {
		return "", false
	}
	code, mkt, ok := strings.Cut(norm, ".")
	if !ok || len(code) != 6 {
		return "", false
	}
	switch mkt {
	case "SH":
		return "SH" + code, true
	case "SZ":
		return "SZ" + code, true
	default:
		return "", false
	}
}

func (e *EastmoneyCNFallback) EnrichCNStockDetail(ctx context.Context, symbol, language string, detail *NormalizedStockDetail) error {
	if e == nil || detail == nil || detail.Market != MarketCN {
		return nil
	}
	emCode, ok := eastmoneyCNCode(symbol)
	if !ok {
		return nil
	}
	base := strings.TrimRight(cmpNonEmpty(e.BaseURL, defaultEastmoneyF10Base), "/")
	cli := e.HTTP
	if cli == nil {
		cli = &http.Client{Timeout: 10 * time.Second}
	}

	var (
		survey    *emCompanySurveyResp
		bonus     *emBonusFinancingResp
		zyAnnual  *emZYZBResp
		zyQuarter *emZYZBResp
		forecast  *emProfitForecastResp
		warnMu    sync.Mutex
		warns     []string
	)
	addWarn := func(label string, err error) {
		if err == nil {
			return
		}
		warnMu.Lock()
		warns = append(warns, fmt.Sprintf("eastmoney %s: %v", label, err))
		warnMu.Unlock()
	}

	var wg sync.WaitGroup
	run := func(label, urlPath string, dst any) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			subCtx, cancel := context.WithTimeout(ctx, stockDetailSubTimeout)
			defer cancel()
			if err := eastmoneyGetJSON(subCtx, cli, base+urlPath, dst); err != nil {
				addWarn(label, err)
			}
		}()
	}

	run("company_survey", "/PC_HSF10/CompanySurvey/PageAjax?code="+emCode, &survey)
	run("bonus", "/PC_HSF10/BonusFinancing/PageAjax?code="+emCode, &bonus)
	run("zyzb_annual", "/PC_HSF10/NewFinanceAnalysis/ZYZBAjaxNew?type=1&code="+emCode, &zyAnnual)
	run("zyzb_quarter", "/PC_HSF10/NewFinanceAnalysis/ZYZBAjaxNew?type=2&code="+emCode, &zyQuarter)
	run("profit_forecast", "/PC_HSF10/ProfitForecast/PageAjax?code="+emCode, &forecast)
	wg.Wait()

	companyType := 4
	if zyAnnual != nil && len(zyAnnual.Data) > 0 {
		companyType = eastmoneyCompanyType(zyAnnual.Data[0].OrgType)
	}

	annualDates := extractEastmoneyDates(zyAnnual, maxFinancialPeriods)
	quarterDates := extractEastmoneyDates(zyQuarter, maxFinancialPeriods)

	var bsAnnual, bsQuarter *emBalanceResp
	var cfAnnual, cfQuarter *emCashFlowResp
	if len(annualDates) > 0 || len(quarterDates) > 0 {
		var wg2 sync.WaitGroup
		fetchStmt := func(label, urlPath string, dst any) {
			wg2.Add(1)
			go func() {
				defer wg2.Done()
				subCtx, cancel := context.WithTimeout(ctx, stockDetailSubTimeout)
				defer cancel()
				if err := eastmoneyGetJSON(subCtx, cli, base+urlPath, dst); err != nil {
					addWarn(label, err)
				}
			}()
		}
		if len(annualDates) > 0 {
			d := strings.Join(annualDates, ",")
			fetchStmt("bs_annual", fmt.Sprintf("/PC_HSF10/NewFinanceAnalysis/zcfzbAjaxNew?companyType=%d&reportDateType=0&reportType=1&dates=%s&code=%s", companyType, d, emCode), &bsAnnual)
			fetchStmt("cf_annual", fmt.Sprintf("/PC_HSF10/NewFinanceAnalysis/xjllbAjaxNew?companyType=%d&reportDateType=0&reportType=1&dates=%s&code=%s", companyType, d, emCode), &cfAnnual)
		}
		if len(quarterDates) > 0 {
			d := strings.Join(quarterDates, ",")
			fetchStmt("bs_quarter", fmt.Sprintf("/PC_HSF10/NewFinanceAnalysis/zcfzbAjaxNew?companyType=%d&reportDateType=0&reportType=1&dates=%s&code=%s", companyType, d, emCode), &bsQuarter)
			fetchStmt("cf_quarter", fmt.Sprintf("/PC_HSF10/NewFinanceAnalysis/xjllbAjaxNew?companyType=%d&reportDateType=0&reportType=1&dates=%s&code=%s", companyType, d, emCode), &cfQuarter)
		}
		wg2.Wait()
	}

	usedEastmoney := false
	if mergeEastmoneyProfile(detail, survey, language) {
		usedEastmoney = true
	}
	if mergeEastmoneyDividends(detail, bonus) {
		usedEastmoney = true
	}
	if mergeEastmoneyFinancials(detail, zyAnnual, zyQuarter, bsAnnual, bsQuarter, cfAnnual, cfQuarter) {
		usedEastmoney = true
	}
	if mergeEastmoneyForecast(detail, forecast, zyQuarter) {
		usedEastmoney = true
	}

	if detail.Stats != nil && detail.Stats.DividendPerShare != nil && detail.Stats.EPSTTM != nil && *detail.Stats.EPSTTM > 0 && *detail.Stats.DividendPerShare >= 0 {
		ratio := (*detail.Stats.DividendPerShare / *detail.Stats.EPSTTM) * 100
		if !math.IsNaN(ratio) && !math.IsInf(ratio, 0) {
			detail.Stats.PayoutRatioTTM = &ratio
			if detail.Dividends != nil {
				detail.Dividends.PayoutRatioTTM = &ratio
			}
		}
	}

	if usedEastmoney && !slices.Contains(detail.Sources, "eastmoney") {
		detail.Sources = append(detail.Sources, "eastmoney")
	}
	if len(warns) > 0 {
		detail.Warnings = append(detail.Warnings, warns...)
	}
	return nil
}

func eastmoneyGetJSON(ctx context.Context, cli *http.Client, targetURL string, dst any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)")
	req.Header.Set("Referer", defaultEastmoneyF10Base+"/")
	resp, err := cli.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return err
	}
	return json.Unmarshal(body, dst)
}

type emCompanySurveyResp struct {
	JBZL []struct {
		OrgName      string          `json:"ORG_NAME"`
		OrgNameEn    string          `json:"ORG_NAME_EN"`
		Abbr         string          `json:"SECURITY_NAME_ABBR"`
		EM2016       string          `json:"EM2016"`
		IndustryCSRC string          `json:"INDUSTRYCSRC1"`
		OrgWeb       string          `json:"ORG_WEB"`
		EmpNum       json.RawMessage `json:"EMP_NUM"`
		Address      string          `json:"ADDRESS"`
		Province     string          `json:"PROVINCE"`
		OrgProfile   string          `json:"ORG_PROFILE"`
	} `json:"jbzl"`
	FXXG []struct {
		FoundDate   string `json:"FOUND_DATE"`
		ListingDate string `json:"LISTING_DATE"`
	} `json:"fxxg"`
}

type emBonusFinancingResp struct {
	FHYX []struct {
		NoticeDate       string `json:"NOTICE_DATE"`
		ImplPlanProfile  string `json:"IMPL_PLAN_PROFILE"`
		AssignProgress   string `json:"ASSIGN_PROGRESS"`
		EquityRecordDate string `json:"EQUITY_RECORD_DATE"`
		ExDividendDate   string `json:"EX_DIVIDEND_DATE"`
		PayCashDate      string `json:"PAY_CASH_DATE"`
	} `json:"fhyx"`
}

type emZYZBResp struct {
	Data []emZYZBRow `json:"data"`
}

type emZYZBRow struct {
	OrgType          string   `json:"ORG_TYPE"`
	ReportDateName   string   `json:"REPORT_DATE_NAME"`
	ReportDate       string   `json:"REPORT_DATE"`
	TotalOperateReve *float64 `json:"TOTALOPERATEREVE"`
	ParentNetProfit  *float64 `json:"PARENTNETPROFIT"`
	XSJLL            *float64 `json:"XSJLL"`
	EPSJB            *float64 `json:"EPSJB"`
}

type emBalanceResp struct {
	Data []struct {
		ReportDate       string   `json:"REPORT_DATE"`
		TotalAssets      *float64 `json:"TOTAL_ASSETS"`
		TotalLiabilities *float64 `json:"TOTAL_LIABILITIES"`
	} `json:"data"`
}

type emCashFlowResp struct {
	Data []struct {
		ReportDate     string   `json:"REPORT_DATE"`
		NetCashOperate *float64 `json:"NETCASH_OPERATE"`
		NetCashInvest  *float64 `json:"NETCASH_INVEST"`
		NetCashFinance *float64 `json:"NETCASH_FINANCE"`
	} `json:"data"`
}

type emProfitForecastResp struct {
	PJTJ []struct {
		DateType        string   `json:"DATE_TYPE"`
		CompreRating    string   `json:"COMPRE_RATING"`
		RatingOrgNum    *float64 `json:"RATING_ORG_NUM"`
		RatingBuyNum    *float64 `json:"RATING_BUY_NUM"`
		RatingAddNum    *float64 `json:"RATING_ADD_NUM"`
		RatingNeutral   *float64 `json:"RATING_NEUTRAL_NUM"`
		RatingReduceNum *float64 `json:"RATING_REDUCE_NUM"`
		RatingSaleNum   *float64 `json:"RATING_SALE_NUM"`
	} `json:"pjtj"`
	YCTJChart []struct {
		Year     int32    `json:"YEAR"`
		YearMark string   `json:"YEAR_MARK"`
		EPS      *float64 `json:"EPS"`
	} `json:"yctj_chart"`
	JGYC []struct {
		Year1     int32    `json:"YEAR1"`
		YearMark1 string   `json:"YEAR_MARK1"`
		EPS1      *float64 `json:"EPS1"`
		Year2     int32    `json:"YEAR2"`
		YearMark2 string   `json:"YEAR_MARK2"`
		EPS2      *float64 `json:"EPS2"`
		Year3     int32    `json:"YEAR3"`
		YearMark3 string   `json:"YEAR_MARK3"`
		EPS3      *float64 `json:"EPS3"`
		Year4     int32    `json:"YEAR4"`
		YearMark4 string   `json:"YEAR_MARK4"`
		EPS4      *float64 `json:"EPS4"`
	} `json:"jgyc"`
}

func eastmoneyCompanyType(orgType string) int {
	switch strings.TrimSpace(orgType) {
	case "银行":
		return 3
	case "保险":
		return 2
	case "证券":
		return 1
	default:
		return 4
	}
}

func extractEastmoneyDates(resp *emZYZBResp, limit int) []string {
	if resp == nil || len(resp.Data) == 0 {
		return nil
	}
	var out []string
	for _, row := range resp.Data {
		d := normalizeDetailDate(row.ReportDate)
		if d == "" || slices.Contains(out, d) {
			continue
		}
		out = append(out, d)
		if len(out) >= limit {
			break
		}
	}
	return out
}

func mergeEastmoneyProfile(detail *NormalizedStockDetail, survey *emCompanySurveyResp, language string) bool {
	if survey == nil || len(survey.JBZL) == 0 {
		return false
	}
	jb := survey.JBZL[0]
	if detail.Profile == nil {
		detail.Profile = &StockProfileInfo{}
	}
	p := detail.Profile
	if p.Name == "" {
		p.Name = strings.TrimSpace(jb.Abbr)
	}
	if p.CompanyName == "" {
		if language == "en" {
			p.CompanyName = cmpNonEmpty(jb.OrgNameEn, jb.OrgName)
		} else {
			p.CompanyName = cmpNonEmpty(jb.OrgName, jb.OrgNameEn)
		}
	}
	if p.Industry == "" {
		p.Industry = cmpNonEmpty(jb.EM2016, jb.IndustryCSRC)
	}
	if p.Website == "" {
		p.Website = strings.TrimSpace(jb.OrgWeb)
	}
	if p.Employees == 0 {
		p.Employees = parseJSONInt64(jb.EmpNum)
	}
	if p.Address == "" {
		p.Address = cmpNonEmpty(jb.Address, jb.Province)
	}
	if p.Description == "" {
		p.Description = strings.TrimSpace(jb.OrgProfile)
	}
	if len(survey.FXXG) > 0 {
		if p.Founded == "" {
			p.Founded = normalizeDetailDate(survey.FXXG[0].FoundDate)
		}
		if p.ListingDate == "" {
			p.ListingDate = normalizeDetailDate(survey.FXXG[0].ListingDate)
		}
	}
	return p.CompanyName != "" || p.Industry != "" || p.Website != "" || p.Description != ""
}

func mergeEastmoneyDividends(detail *NormalizedStockDetail, bonus *emBonusFinancingResp) bool {
	if bonus == nil || len(bonus.FHYX) == 0 {
		return false
	}
	var history []StockDividendHistory
	for _, row := range bonus.FHYX {
		plan := strings.TrimSpace(row.ImplPlanProfile)
		if plan == "" || strings.Contains(plan, "不分配") {
			continue
		}
		amt := parseEastmoneyDividendPerShare(plan)
		exDate := normalizeDetailDate(row.ExDividendDate)
		payDate := normalizeDetailDate(row.PayCashDate)
		recDate := normalizeDetailDate(row.EquityRecordDate)
		if amt == nil && exDate == "" && payDate == "" {
			continue
		}
		history = append(history, StockDividendHistory{
			Desc:        plan,
			Amount:      amt,
			Currency:    "CNY",
			ExDate:      exDate,
			RecordDate:  recDate,
			PaymentDate: payDate,
		})
		if len(history) >= 6 {
			break
		}
	}
	if len(history) == 0 {
		return false
	}
	if detail.Dividends == nil {
		detail.Dividends = &StockDividendInfo{}
	}
	d := detail.Dividends
	if d.YieldTTM == nil && detail.Stats != nil {
		d.YieldTTM = cloneOptFloat(detail.Stats.DividendYieldTTM)
	}
	if len(d.History) == 0 {
		d.History = history
	}
	if d.Currency == "" {
		d.Currency = "CNY"
	}
	for _, h := range history {
		if d.LatestAmount == nil && h.Amount != nil {
			d.LatestAmount = cloneOptFloat(h.Amount)
		}
		if d.LastExDate == "" && h.ExDate != "" {
			d.LastExDate = h.ExDate
		}
		if d.LastPayDate == "" && h.PaymentDate != "" {
			d.LastPayDate = h.PaymentDate
		}
	}
	return true
}

func parseEastmoneyDividendPerShare(plan string) *float64 {
	m := cnBonusPlanRe.FindStringSubmatch(plan)
	if len(m) < 3 {
		return nil
	}
	base := 10.0
	if m[1] != "" {
		if b, err := strconv.ParseFloat(m[1], 64); err == nil && b > 0 {
			base = b
		}
	}
	payout, err := strconv.ParseFloat(m[2], 64)
	if err != nil {
		return nil
	}
	perShare := payout / base
	return &perShare
}

func mergeEastmoneyFinancials(detail *NormalizedStockDetail, zyAnnual, zyQuarter *emZYZBResp, bsAnnual, bsQuarter *emBalanceResp, cfAnnual, cfQuarter *emCashFlowResp) bool {
	ann := buildEastmoneyStatementSet(zyAnnual, bsAnnual, cfAnnual, true)
	qtr := buildEastmoneyStatementSet(zyQuarter, bsQuarter, cfQuarter, false)
	if len(ann.Income) == 0 && len(ann.Balance) == 0 && len(ann.CashFlow) == 0 &&
		len(qtr.Income) == 0 && len(qtr.Balance) == 0 && len(qtr.CashFlow) == 0 {
		return false
	}
	if detail.Financials == nil {
		detail.Financials = &StockFinancialsInfo{Currency: "CNY"}
	}
	if detail.Financials.Currency == "" {
		detail.Financials.Currency = "CNY"
	}
	detail.Financials.Annual = ann
	detail.Financials.Quarterly = qtr
	return true
}

func buildEastmoneyStatementSet(zy *emZYZBResp, bs *emBalanceResp, cf *emCashFlowResp, annual bool) StockFinancialStatementSet {
	var set StockFinancialStatementSet
	if zy != nil && len(zy.Data) > 0 {
		type incRow struct {
			date string
			pt   StockIncomePoint
		}
		var rows []incRow
		for _, r := range zy.Data {
			dt := normalizeDetailDate(r.ReportDate)
			if dt == "" {
				continue
			}
			pt := StockIncomePoint{
				Label:     formatEastmoneyPeriodLabel(dt, annual),
				Revenue:   cloneOptFloat(r.TotalOperateReve),
				NetIncome: cloneOptFloat(r.ParentNetProfit),
				NetMargin: cloneOptFloat(r.XSJLL),
				EPS:       cloneOptFloat(r.EPSJB),
			}
			if pt.NetMargin == nil && pt.Revenue != nil && *pt.Revenue > 0 && pt.NetIncome != nil {
				m := (*pt.NetIncome / *pt.Revenue) * 100
				pt.NetMargin = &m
			}
			if pt.Revenue != nil || pt.NetIncome != nil {
				rows = append(rows, incRow{date: dt, pt: pt})
			}
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i].date < rows[j].date })
		if len(rows) > maxFinancialPeriods {
			rows = rows[len(rows)-maxFinancialPeriods:]
		}
		for _, row := range rows {
			set.Income = append(set.Income, row.pt)
		}
	}
	if bs != nil && len(bs.Data) > 0 {
		type balRow struct {
			date string
			pt   StockBalancePoint
		}
		var rows []balRow
		for _, r := range bs.Data {
			dt := normalizeDetailDate(r.ReportDate)
			if dt == "" {
				continue
			}
			pt := StockBalancePoint{
				Label:       formatEastmoneyPeriodLabel(dt, annual),
				Assets:      cloneOptFloat(r.TotalAssets),
				Liabilities: cloneOptFloat(r.TotalLiabilities),
			}
			if pt.Assets != nil && *pt.Assets > 0 && pt.Liabilities != nil {
				ratio := (*pt.Liabilities / *pt.Assets) * 100
				pt.DebtRatio = &ratio
			}
			if pt.Assets != nil || pt.Liabilities != nil {
				rows = append(rows, balRow{date: dt, pt: pt})
			}
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i].date < rows[j].date })
		if len(rows) > maxFinancialPeriods {
			rows = rows[len(rows)-maxFinancialPeriods:]
		}
		for _, row := range rows {
			set.Balance = append(set.Balance, row.pt)
		}
	}
	if cf != nil && len(cf.Data) > 0 {
		type cfRow struct {
			date string
			pt   StockCashFlowPoint
		}
		var rows []cfRow
		for _, r := range cf.Data {
			dt := normalizeDetailDate(r.ReportDate)
			if dt == "" {
				continue
			}
			pt := StockCashFlowPoint{
				Label:     formatEastmoneyPeriodLabel(dt, annual),
				Operating: cloneOptFloat(r.NetCashOperate),
				Investing: cloneOptFloat(r.NetCashInvest),
				Financing: cloneOptFloat(r.NetCashFinance),
			}
			if pt.Operating != nil || pt.Investing != nil || pt.Financing != nil {
				rows = append(rows, cfRow{date: dt, pt: pt})
			}
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i].date < rows[j].date })
		if len(rows) > maxFinancialPeriods {
			rows = rows[len(rows)-maxFinancialPeriods:]
		}
		for _, row := range rows {
			set.CashFlow = append(set.CashFlow, row.pt)
		}
	}
	return set
}

func formatEastmoneyPeriodLabel(isoDate string, annual bool) string {
	t, err := time.Parse("2006-01-02", isoDate)
	if err != nil {
		return isoDate
	}
	if annual {
		return fmt.Sprintf("'%02d", t.Year()%100)
	}
	q := (int(t.Month())-1)/3 + 1
	return fmt.Sprintf("Q%d '%02d", q, t.Year()%100)
}

func mergeEastmoneyForecast(detail *NormalizedStockDetail, pf *emProfitForecastResp, zyQuarter *emZYZBResp) bool {
	used := false
	if pf != nil {
		if detail.Ratings == nil {
			for _, p := range pf.PJTJ {
				org := optFloatInt32(p.RatingOrgNum)
				sb := optFloatInt32(p.RatingBuyNum)
				buy := optFloatInt32(p.RatingAddNum)
				hold := optFloatInt32(p.RatingNeutral)
				under := optFloatInt32(p.RatingReduceNum)
				sell := optFloatInt32(p.RatingSaleNum)
				if org == 0 {
					org = sb + buy + hold + under + sell
				}
				if org == 0 && strings.TrimSpace(p.CompreRating) == "" {
					continue
				}
				rec := normalizeEastmoneyRating(p.CompreRating)
				if rec == "" {
					rec = deriveRecommendFromCounts(sb, buy, hold, under, sell)
				}
				detail.Ratings = &StockAnalystRating{
					StrongBuy: sb,
					Buy:       buy,
					Hold:      hold,
					Under:     under,
					Sell:      sell,
					Total:     org,
					Recommend: rec,
					Currency:  "CNY",
				}
				used = true
				break
			}
		}
		if detail.Earnings == nil {
			var pts []StockEarningsItem
			for _, row := range pf.YCTJChart {
				if row.Year == 0 || row.EPS == nil {
					continue
				}
				released := strings.EqualFold(strings.TrimSpace(row.YearMark), "A")
				label := fmt.Sprintf("'%02d", row.Year%100)
				if !released {
					label += "E"
				}
				pt := StockEarningsItem{
					Label:      label,
					FiscalYear: row.Year,
					Released:   released,
				}
				if released {
					pt.Actual = cloneOptFloat(row.EPS)
				} else {
					pt.Estimate = cloneOptFloat(row.EPS)
				}
				pts = append(pts, pt)
			}
			if len(pts) == 0 && len(pf.JGYC) > 0 {
				j := pf.JGYC[0]
				for _, item := range []struct {
					y int32
					m string
					v *float64
				}{
					{j.Year1, j.YearMark1, j.EPS1},
					{j.Year2, j.YearMark2, j.EPS2},
					{j.Year3, j.YearMark3, j.EPS3},
					{j.Year4, j.YearMark4, j.EPS4},
				} {
					if item.y == 0 || item.v == nil {
						continue
					}
					released := strings.EqualFold(strings.TrimSpace(item.m), "A")
					label := fmt.Sprintf("'%02d", item.y%100)
					if !released {
						label += "E"
					}
					pt := StockEarningsItem{Label: label, FiscalYear: item.y, Released: released}
					if released {
						pt.Actual = cloneOptFloat(item.v)
					} else {
						pt.Estimate = cloneOptFloat(item.v)
					}
					pts = append(pts, pt)
				}
			}
			if len(pts) > 0 {
				sort.Slice(pts, func(i, j int) bool { return pts[i].FiscalYear < pts[j].FiscalYear })
				nextDate := ""
				if detail.Stats != nil {
					nextDate = detail.Stats.NextEarningsDate
				}
				detail.Earnings = &StockEarningsInfo{
					NextDate: nextDate,
					Period:   "annual",
					Points:   pts,
				}
				used = true
			}
		}
	}
	if detail.Earnings == nil && zyQuarter != nil && len(zyQuarter.Data) > 0 {
		type qRow struct {
			date string
			pt   StockEarningsItem
		}
		var rows []qRow
		for _, r := range zyQuarter.Data {
			dt := normalizeDetailDate(r.ReportDate)
			if dt == "" || r.EPSJB == nil {
				continue
			}
			t, err := time.Parse("2006-01-02", dt)
			if err != nil {
				continue
			}
			rows = append(rows, qRow{
				date: dt,
				pt: StockEarningsItem{
					Label:      formatEastmoneyPeriodLabel(dt, false),
					FiscalYear: int32(t.Year()),
					Actual:     cloneOptFloat(r.EPSJB),
					Released:   true,
				},
			})
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i].date < rows[j].date })
		if len(rows) > 5 {
			rows = rows[len(rows)-5:]
		}
		if len(rows) > 0 {
			pts := make([]StockEarningsItem, 0, len(rows))
			for _, row := range rows {
				pts = append(pts, row.pt)
			}
			nextDate := ""
			if detail.Stats != nil {
				nextDate = detail.Stats.NextEarningsDate
			}
			detail.Earnings = &StockEarningsInfo{
				NextDate: nextDate,
				Period:   "quarterly",
				Points:   pts,
			}
			used = true
		}
	}
	return used
}

func normalizeEastmoneyRating(raw string) string {
	switch strings.TrimSpace(raw) {
	case "买入":
		return "buy"
	case "强烈推荐", "强买":
		return "strong_buy"
	case "增持", "推荐":
		return "buy"
	case "中性", "持有":
		return "hold"
	case "减持":
		return "underperform"
	case "卖出":
		return "sell"
	default:
		return normalizeRecommend(raw)
	}
}

func optFloatInt32(p *float64) int32 {
	if p == nil || math.IsNaN(*p) || math.IsInf(*p, 0) {
		return 0
	}
	return int32(math.Round(*p))
}

func parseJSONInt64(raw json.RawMessage) int64 {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" {
		return 0
	}
	s = strings.Trim(s, `"`)
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0
	}
	return n
}
