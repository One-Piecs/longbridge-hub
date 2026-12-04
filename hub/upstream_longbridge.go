package hub

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	lb "github.com/longbridge/openapi-go"
	lbconfig "github.com/longbridge/openapi-go/config"
	lbhttp "github.com/longbridge/openapi-go/http"
	"github.com/longbridge/openapi-go/oauth"
	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
	protocol "github.com/longbridge/openapi-protocol/go"
	lbclient "github.com/longbridge/openapi-protocol/go/client"
	"google.golang.org/protobuf/proto"
)

const (
	defaultQuoteWSURL = "wss://openapi-quote.longbridge.com/v2"
	metaCacheTTL      = 5 * time.Minute
	wsRequestTimeout  = 15 * time.Second
)

var upstreamCodeRe = regexp.MustCompile(`\b(301\d{3})\b`)

var periodToProto = map[PeriodKey]quotev1.Period{
	Period1m:  quotev1.Period_ONE_MINUTE,
	Period2m:  quotev1.Period_TWO_MINUTE,
	Period3m:  quotev1.Period_THREE_MINUTE,
	Period5m:  quotev1.Period_FIVE_MINUTE,
	Period10m: quotev1.Period_TEN_MINUTE,
	Period15m: quotev1.Period_FIFTEEN_MINUTE,
	Period20m: quotev1.Period_TWENTY_MINUTE,
	Period30m: quotev1.Period_THIRTY_MINUTE,
	Period45m: quotev1.Period_FORTY_FIVE_MINUTE,
	Period1h:  quotev1.Period_SIXTY_MINUTE,
	Period2h:  quotev1.Period_TWO_HOUR,
	Period3h:  quotev1.Period_THREE_HOUR,
	Period4h:  quotev1.Period_FOUR_HOUR,
	Period1d:  quotev1.Period_DAY,
	Period1w:  quotev1.Period_WEEK,
	Period1M:  quotev1.Period_MONTH,
	Period1Q:  quotev1.Period_QUARTER,
	Period1y:  quotev1.Period_YEAR,
}

var channelToProto = map[SubscribeChannel]quotev1.SubType{
	ChannelQuote:   quotev1.SubType_QUOTE,
	ChannelDepth:   quotev1.SubType_DEPTH,
	ChannelBrokers: quotev1.SubType_BROKERS,
	ChannelTrades:  quotev1.SubType_TRADE,
}

var calcIndexToProto = map[CalcIndexKey]quotev1.CalcIndex{
	CalcLastDone:              quotev1.CalcIndex_CALCINDEX_LAST_DONE,
	CalcChangeValue:           quotev1.CalcIndex_CALCINDEX_CHANGE_VAL,
	CalcChangeRate:            quotev1.CalcIndex_CALCINDEX_CHANGE_RATE,
	CalcVolume:                quotev1.CalcIndex_CALCINDEX_VOLUME,
	CalcTurnover:              quotev1.CalcIndex_CALCINDEX_TURNOVER,
	CalcYtdChangeRate:         quotev1.CalcIndex_CALCINDEX_YTD_CHANGE_RATE,
	CalcTurnoverRate:          quotev1.CalcIndex_CALCINDEX_TURNOVER_RATE,
	CalcTotalMarketValue:      quotev1.CalcIndex_CALCINDEX_TOTAL_MARKET_VALUE,
	CalcCapitalFlow:           quotev1.CalcIndex_CALCINDEX_CAPITAL_FLOW,
	CalcAmplitude:             quotev1.CalcIndex_CALCINDEX_AMPLITUDE,
	CalcVolumeRatio:           quotev1.CalcIndex_CALCINDEX_VOLUME_RATIO,
	CalcPeTtmRatio:            quotev1.CalcIndex_CALCINDEX_PE_TTM_RATIO,
	CalcPbRatio:               quotev1.CalcIndex_CALCINDEX_PB_RATIO,
	CalcDividendRatioTtm:      quotev1.CalcIndex_CALCINDEX_DIVIDEND_RATIO_TTM,
	CalcFiveDayChangeRate:     quotev1.CalcIndex_CALCINDEX_FIVE_DAY_CHANGE_RATE,
	CalcTenDayChangeRate:      quotev1.CalcIndex_CALCINDEX_TEN_DAY_CHANGE_RATE,
	CalcHalfYearChangeRate:    quotev1.CalcIndex_CALCINDEX_HALF_YEAR_CHANGE_RATE,
	CalcFiveMinutesChangeRate: quotev1.CalcIndex_CALCINDEX_FIVE_MINUTES_CHANGE_RATE,
}

var tradeStatusLabels = map[quotev1.TradeStatus]string{
	quotev1.TradeStatus_NORMAL:               "Normal",
	quotev1.TradeStatus_HALTED:               "Halted",
	quotev1.TradeStatus_DELISTED:             "Delisted",
	quotev1.TradeStatus_FUSE:                 "Fuse",
	quotev1.TradeStatus_PREPARE_LIST:         "PrepareList",
	quotev1.TradeStatus_CODE_MOVED:           "CodeMoved",
	quotev1.TradeStatus_TO_BE_OPENED:         "ToBeOpened",
	quotev1.TradeStatus_SPLIT_STOCK_HALTS:    "SplitStockHalts",
	quotev1.TradeStatus_EXPIRED:              "Expired",
	quotev1.TradeStatus_WARRANT_PREPARE_LIST: "WarrantPrepareList",
	quotev1.TradeStatus_SUSPEND_TRADE:        "Suspend",
}

type silentWarnLogger struct {
	lastErrUnix atomic.Int64
}

func (*silentWarnLogger) SetLevel(string)       {}
func (*silentWarnLogger) Info(string)           {}
func (*silentWarnLogger) Infof(string, ...any)  {}
func (*silentWarnLogger) Debug(string)          {}
func (*silentWarnLogger) Debugf(string, ...any) {}
func (*silentWarnLogger) Warn(string)           {}
func (*silentWarnLogger) Warnf(string, ...any)  {}

func (l *silentWarnLogger) shouldLogError() bool {
	now := time.Now().Unix()
	prev := l.lastErrUnix.Load()
	if now-prev < 10 {
		return false
	}
	return l.lastErrUnix.CompareAndSwap(prev, now)
}

func (l *silentWarnLogger) Error(msg string) {
	if l.shouldLogError() {
		fmt.Fprintf(os.Stderr, "[longbridge-hub] sdk error: %s\n", msg)
	}
}

func (l *silentWarnLogger) Errorf(msg string, args ...any) {
	if l.shouldLogError() {
		fmt.Fprintf(os.Stderr, "[longbridge-hub] sdk error: %s\n", fmt.Sprintf(msg, args...))
	}
}

type pushQuoteState struct {
	lastDone string
	open     string
	high     string
	low      string
	volume   int64
	turnover string
}

type incomingPush struct {
	cmd    uint32
	packet *protocol.Packet
}

// LongbridgeUpstream is a strictly read-only Longbridge Quote OpenAPI adapter
// running over a single openapi-protocol WebSocket connection.
// Never initializes TradeContext or calls account/order mutation APIs.
type LongbridgeUpstream struct {
	config HubConfig

	mu                sync.RWMutex
	client            lbclient.Client
	httpClient        *lbhttp.Client
	authMode          string
	authStatus        string
	authReason        string
	listeners         UpstreamListeners
	cachedMeta        *UpstreamMeta
	metaExp           time.Time
	closed            bool
	pushWorkerStarted bool
	lastPanicLogUnix  atomic.Int64

	subMu         sync.Mutex
	directSubs    map[string]map[SubscribeChannel]bool
	candleBacking map[string]bool

	pushStateMu     sync.Mutex
	pushQuoteStates map[string]*pushQuoteState

	candleAgg *candlestickAggregator

	pushCh   chan incomingPush
	pushStop chan struct{}
	pushWG   sync.WaitGroup
}

func NewLongbridgeUpstream(cfg HubConfig) *LongbridgeUpstream {
	return &LongbridgeUpstream{
		config:          cfg,
		authMode:        "none",
		authStatus:      "auth_required",
		authReason:      "Not initialized",
		directSubs:      make(map[string]map[SubscribeChannel]bool),
		candleBacking:   make(map[string]bool),
		pushQuoteStates: make(map[string]*pushQuoteState),
		candleAgg:       newCandlestickAggregator(cfg.PushCandlestickMode),
		pushCh:          make(chan incomingPush, 4096),
		pushStop:        make(chan struct{}),
	}
}

// Init authenticates (non-interactively) and establishes the single upstream quote WebSocket.
func (u *LongbridgeUpstream) Init(ctx context.Context) UpstreamMeta {
	hasAPIKey := u.config.AppKey != "" && u.config.AppSecret != "" && u.config.AccessToken != ""

	if u.config.AuthMode == "apikey" || (u.config.AuthMode == "auto" && hasAPIKey) {
		if !hasAPIKey {
			u.setDegraded("apikey", "auth_required", "Missing LONGBRIDGE_APP_KEY / LONGBRIDGE_APP_SECRET / LONGBRIDGE_ACCESS_TOKEN")
			meta, _ := u.Meta(ctx)
			return meta
		}
		sdkCfg, err := u.buildSDKConfig(nil, u.config.AppKey, u.config.AppSecret, u.config.AccessToken)
		if err != nil {
			u.setDegraded("apikey", "error", err.Error())
			meta, _ := u.Meta(ctx)
			return meta
		}
		return u.connectWithConfig(ctx, "apikey", sdkCfg)
	}

	clientID := u.config.OAuthClientID
	if clientID == "" && u.config.OAuthConfigPath != "" {
		clientID = ReadSavedOAuthClientID(u.config.OAuthConfigPath)
	}
	if clientID == "" {
		u.setDegraded("none", "auth_required", `OAuth not configured; run "longbridge-hub auth" to authenticate`)
		meta, _ := u.Meta(ctx)
		return meta
	}

	tokenPath := ResolveOAuthTokenPath(clientID, "")
	if _, err := os.Stat(tokenPath); err != nil {
		u.setDegraded("oauth", "auth_required", fmt.Sprintf(`OAuth token file missing at %s; run "longbridge-hub auth"`, tokenPath))
		meta, _ := u.Meta(ctx)
		return meta
	}

	o, err := buildOAuthNonInteractive(ctx, clientID, u.config.OAuthCallbackPort, u.config.Region, u.config.UpstreamProxy)
	if err != nil {
		if hubErr, ok := errors.AsType[*HubError](err); ok && hubErr.Code == "AUTH_REQUIRED" {
			u.setDegraded("oauth", "auth_required", hubErr.Message)
		} else {
			u.setDegraded("oauth", "error", err.Error())
		}
		meta, _ := u.Meta(ctx)
		return meta
	}

	return u.InitWithOAuth(ctx, o)
}

// InitWithOAuth connects the upstream quote WebSocket using an already-authorized OAuth client.
func (u *LongbridgeUpstream) InitWithOAuth(ctx context.Context, o *oauth.OAuth) UpstreamMeta {
	sdkCfg, err := u.buildSDKConfig(o, "", "", "")
	if err != nil {
		u.setDegraded("oauth", "error", err.Error())
		meta, _ := u.Meta(ctx)
		return meta
	}
	return u.connectWithConfig(ctx, "oauth", sdkCfg)
}

func buildOAuthNonInteractive(ctx context.Context, clientID string, callbackPort int, region, upstreamProxy string) (*oauth.OAuth, error) {
	buildCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	var authURL string
	o := newOAuthClient(clientID, callbackPort, region).
		OnOpenURL(func(url string) {
			authURL = url
			cancel()
		})

	if err := o.Build(WithOAuthHTTPClient(buildCtx, upstreamProxy)); err != nil {
		if authURL != "" {
			return nil, NewHubError(503, "AUTH_REQUIRED", fmt.Sprintf(`OAuth token missing or expired (%s); run "longbridge-hub auth" to authorize`, authURL))
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, fmt.Errorf("timed out loading OAuth token: %w", err)
		}
		return nil, err
	}
	return o, nil
}

func (u *LongbridgeUpstream) buildSDKConfig(o *oauth.OAuth, appKey, appSecret, accessToken string) (*lbconfig.Config, error) {
	opts := make([]lbconfig.Option, 0, 2)
	if o != nil {
		opts = append(opts, lbconfig.WithOAuthClient(o))
	} else {
		opts = append(opts, lbconfig.WithConfigKey(appKey, appSecret, accessToken))
	}
	sdkCfg, err := lbconfig.New(opts...)
	if err != nil {
		return nil, err
	}
	if u.config.Region == "cn" && !lbconfig.IsStaging() {
		sdkCfg.HttpURL = cmp.Or(os.Getenv("LONGBRIDGE_HTTP_URL"), os.Getenv("LONGPORT_HTTP_URL"), "https://openapi.longbridge.cn")
		sdkCfg.QuoteUrl = cmp.Or(os.Getenv("LONGBRIDGE_QUOTE_URL"), os.Getenv("LONGPORT_QUOTE_URL"), "wss://openapi-quote.longbridge.cn/v2")
	}
	if u.config.UpstreamProxy != "" {
		httpCli, err := NewUpstreamHTTPClient(u.config.UpstreamProxy, cmp.Or(sdkCfg.HTTPTimeout, 30*time.Second))
		if err != nil {
			return nil, err
		}
		sdkCfg.Client = httpCli
	}
	sdkCfg.EnableOvernight = true
	sdkCfg.QuoteTransport = "ws"
	switch u.config.Language {
	case "en":
		sdkCfg.Language = lb.LanguageEN
	case "zh-HK":
		sdkCfg.Language = lb.LanguageZHHK
	default:
		sdkCfg.Language = lb.LanguageZHCN
	}
	return sdkCfg, nil
}

func (u *LongbridgeUpstream) connectWithConfig(ctx context.Context, authMode string, sdkCfg *lbconfig.Config) UpstreamMeta {
	httpCli, err := lbhttp.NewFromCfg(sdkCfg)
	if err != nil {
		u.setDegraded(authMode, "error", fmt.Sprintf("create http client: %v", err))
		meta, _ := u.Meta(ctx)
		return meta
	}

	quoteURL := cmp.Or(sdkCfg.QuoteUrl, defaultQuoteWSURL)
	authTimeout := cmp.Or(sdkCfg.AuthTimeout, 30*time.Second)
	dialTimeout := cmp.Or(sdkCfg.Timeout, 25*time.Second)

	fetchOTP := func(parent context.Context) (string, error) {
		tokCtx, cancel := context.WithTimeout(parent, authTimeout)
		defer cancel()
		return httpCli.GetOTPV2(tokCtx)
	}

	// Pre-fetch the initial OTP token before opening the WebSocket so an
	// unauthenticated socket never sits idle waiting on a slow proxy HTTP call.
	initialToken, err := fetchOTP(ctx)
	if err != nil {
		u.setDegraded(authMode, "error", err.Error())
		meta, _ := u.Meta(ctx)
		return meta
	}

	cl := lbclient.New(
		lbclient.WithLogger(&silentWarnLogger{}),
		lbclient.WithConnectMetadata(map[string]string{"need_over_night_quote": "true"}),
	)

	// Register push handlers BEFORE Dial so protocol.Subscribe map is never mutated concurrently with reads.
	cl.Subscribe(uint32(quotev1.Command_PushQuoteData), func(p *protocol.Packet) {
		u.enqueuePush(uint32(quotev1.Command_PushQuoteData), p)
	})
	cl.Subscribe(uint32(quotev1.Command_PushTradeData), func(p *protocol.Packet) {
		u.enqueuePush(uint32(quotev1.Command_PushTradeData), p)
	})
	cl.Subscribe(uint32(quotev1.Command_PushDepthData), func(p *protocol.Packet) {
		u.enqueuePush(uint32(quotev1.Command_PushDepthData), p)
	})
	cl.Subscribe(uint32(quotev1.Command_PushBrokersData), func(p *protocol.Packet) {
		u.enqueuePush(uint32(quotev1.Command_PushBrokersData), p)
	})
	cl.AfterReconnected(func() {
		u.resubscribeAll()
	})

	var tokenMu sync.Mutex
	dialOpts := []lbclient.DialOption{
		lbclient.WithAuthTokenGetter(func() (string, error) {
			tokenMu.Lock()
			tok := initialToken
			initialToken = ""
			tokenMu.Unlock()
			if tok != "" {
				return tok, nil
			}
			return fetchOTP(context.Background())
		}),
		lbclient.AuthTimeout(authTimeout),
		lbclient.DialTimeout(dialTimeout),
		lbclient.Keepalive(20 * time.Second),
		lbclient.KeepaliveTimeout(60 * time.Second),
	}
	if sdkCfg.MinGzipSize > 0 {
		dialOpts = append(dialOpts, lbclient.MinGzipSize(sdkCfg.MinGzipSize))
	}
	if sdkCfg.ReadBufferSize > 0 {
		dialOpts = append(dialOpts, lbclient.ReadBufferSize(sdkCfg.ReadBufferSize))
	}
	if sdkCfg.ReadQueueSize > 0 {
		dialOpts = append(dialOpts, lbclient.ReadQueueSize(sdkCfg.ReadQueueSize))
	}
	if sdkCfg.WriteQueueSize > 0 {
		dialOpts = append(dialOpts, lbclient.WriteQueueSize(sdkCfg.WriteQueueSize))
	}

	handshake := &protocol.Handshake{
		Version:  1,
		Codec:    protocol.CodecProtobuf,
		Platform: protocol.PlatformOpenapi,
	}

	if err := cl.Dial(ctx, quoteURL, handshake, dialOpts...); err != nil {
		_ = cl.Close(err)
		u.setDegraded(authMode, "error", err.Error())
		meta, _ := u.Meta(ctx)
		return meta
	}

	u.mu.Lock()
	if u.closed {
		u.mu.Unlock()
		_ = cl.Close(nil)
		return UpstreamMeta{
			Ready:    false,
			Status:   "error",
			AuthMode: authMode,
			Reason:   "upstream closed",
			Packages: make([]UpstreamPackageInfo, 0),
		}
	}
	if u.client != nil {
		_ = u.client.Close(nil)
	}
	u.client = cl
	u.httpClient = httpCli
	u.authMode = authMode
	u.authStatus = "connected"
	u.authReason = ""
	u.cachedMeta = nil
	if !u.pushWorkerStarted {
		u.pushWorkerStarted = true
		u.pushWG.Go(u.runPushWorker)
	}
	u.mu.Unlock()

	meta, err := u.Meta(ctx)
	if err != nil {
		u.setDegraded(authMode, "error", err.Error())
		return UpstreamMeta{
			Ready:    false,
			Status:   "error",
			AuthMode: authMode,
			Reason:   err.Error(),
			Packages: make([]UpstreamPackageInfo, 0),
		}
	}
	if !meta.Ready {
		u.setDegraded(authMode, cmp.Or(meta.Status, "error"), meta.Reason)
	}
	return meta
}

// RetryStartupInit retries initFn with exponential backoff while startup failed
// with a transient status (anything other than Ready or "auth_required").
// It stops as soon as initFn returns Ready, status "auth_required", or ctx is done.
func RetryStartupInit(
	ctx context.Context,
	initialDelay time.Duration,
	maxDelay time.Duration,
	initFn func(context.Context) UpstreamMeta,
	onAttempt func(attempt int, meta UpstreamMeta, nextDelay time.Duration),
) UpstreamMeta {
	if initialDelay <= 0 {
		initialDelay = 5 * time.Second
	}
	if maxDelay < initialDelay {
		maxDelay = initialDelay
	}

	delay := initialDelay
	var lastMeta UpstreamMeta
	for attempt := 1; ; attempt++ {
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return lastMeta
		case <-timer.C:
		}

		meta := initFn(ctx)
		lastMeta = meta
		if ctx.Err() != nil && !meta.Ready {
			return meta
		}
		if meta.Ready || meta.Status == "auth_required" {
			if onAttempt != nil {
				onAttempt(attempt, meta, 0)
			}
			return meta
		}

		nextDelay := min(delay*2, maxDelay)
		if onAttempt != nil {
			onAttempt(attempt, meta, nextDelay)
		}
		delay = nextDelay
	}
}

func (u *LongbridgeUpstream) setDegraded(authMode, status, reason string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.client != nil {
		_ = u.client.Close(nil)
		u.client = nil
	}
	u.authMode = authMode
	u.authStatus = status
	u.authReason = reason
	u.cachedMeta = nil
}

func (u *LongbridgeUpstream) SetListeners(listeners UpstreamListeners) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.listeners = listeners
}

func (u *LongbridgeUpstream) Close() error {
	u.mu.Lock()
	if u.closed {
		u.mu.Unlock()
		return nil
	}
	u.closed = true
	cl := u.client
	u.client = nil
	close(u.pushStop)
	u.mu.Unlock()

	var err error
	if cl != nil {
		err = cl.Close(nil)
	}
	u.pushWG.Wait()
	return err
}

func (u *LongbridgeUpstream) requireClient() (lbclient.Client, string, error) {
	u.mu.RLock()
	cl := u.client
	authStatus := u.authStatus
	authReason := u.authReason
	authMode := u.authMode
	u.mu.RUnlock()

	if cl == nil {
		code := "UPSTREAM_UNAVAILABLE"
		if authStatus == "auth_required" {
			code = "AUTH_REQUIRED"
		}
		reason := cmp.Or(authReason, "Longbridge QuoteContext is not initialized")
		return nil, authMode, NewHubError(503, code, reason)
	}
	return cl, authMode, nil
}

func (u *LongbridgeUpstream) logWSDoPanic(cmd quotev1.Command, r any) {
	now := time.Now().Unix()
	prev := u.lastPanicLogUnix.Load()
	if now-prev < 10 || !u.lastPanicLogUnix.CompareAndSwap(prev, now) {
		return
	}
	fmt.Fprintf(os.Stderr, "[longbridge-hub] recovered wsDo panic (%s): %v\n", cmd.String(), r)
}

func (u *LongbridgeUpstream) wsDo(ctx context.Context, cmd quotev1.Command, req proto.Message, resp proto.Message) (err error) {
	cl, _, err := u.requireClient()
	if err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	defer func() {
		if r := recover(); r != nil {
			u.logWSDoPanic(cmd, r)
			err = NewHubError(503, "UPSTREAM_UNAVAILABLE", fmt.Sprintf("upstream quote websocket reconnecting (%s)", cmd.String()))
		}
	}()
	ctx, cancel := context.WithTimeout(ctx, wsRequestTimeout)
	defer cancel()
	pkt, err := cl.Do(ctx, &lbclient.Request{
		Cmd:  uint32(cmd),
		Body: req,
	})
	if err != nil {
		if ctx.Err() != nil {
			// The request was already written, so the upstream may have acted on it.
			err = fmt.Errorf("%w: %w", ctx.Err(), err)
		}
		return MapLongbridgeError(err)
	}
	if resp == nil || pkt == nil {
		return nil
	}
	if err := pkt.Unmarshal(resp); err != nil {
		return NewHubError(502, "UPSTREAM_DECODE_ERROR", fmt.Sprintf("decode %s: %v", cmd.String(), err))
	}
	return nil
}

func (u *LongbridgeUpstream) Meta(ctx context.Context) (UpstreamMeta, error) {
	u.mu.RLock()
	if u.client == nil {
		meta := UpstreamMeta{
			Ready:    false,
			Status:   u.authStatus,
			AuthMode: u.authMode,
			Reason:   u.authReason,
			Packages: make([]UpstreamPackageInfo, 0),
		}
		u.mu.RUnlock()
		return meta, nil
	}
	if u.cachedMeta != nil && time.Now().Before(u.metaExp) {
		meta := cloneMeta(*u.cachedMeta)
		u.mu.RUnlock()
		return meta, nil
	}
	authMode := u.authMode
	u.mu.RUnlock()

	var resp quotev1.UserQuoteProfileResponse
	err := u.wsDo(ctx, quotev1.Command_QueryUserQuoteProfile, &quotev1.UserQuoteProfileRequest{
		Language: u.config.Language,
	}, &resp)
	if err != nil {
		mapped := MapLongbridgeError(err)
		return UpstreamMeta{
			Ready:    false,
			Status:   "error",
			AuthMode: authMode,
			Reason:   mapped.Message,
			Packages: make([]UpstreamPackageInfo, 0),
		}, nil
	}

	pkgs := make([]UpstreamPackageInfo, 0)
	if detail := resp.GetQuoteLevelDetail(); detail != nil {
		for _, p := range detail.GetByPackageKey() {
			if p == nil {
				continue
			}
			pkgs = append(pkgs, UpstreamPackageInfo{
				Key:         p.GetKey(),
				Name:        p.GetName(),
				Description: p.GetDescription(),
				StartAt:     unixToISOUTC(p.GetStart()),
				EndAt:       unixToISOUTC(p.GetEnd()),
			})
		}
		slices.SortFunc(pkgs, func(a, b UpstreamPackageInfo) int {
			return cmp.Compare(a.Key, b.Key)
		})
	}

	meta := UpstreamMeta{
		Ready:      true,
		Status:     "connected",
		AuthMode:   authMode,
		MemberID:   new(resp.GetMemberId()),
		QuoteLevel: resp.GetQuoteLevel(),
		Packages:   pkgs,
	}

	u.mu.Lock()
	cached := cloneMeta(meta)
	u.cachedMeta = &cached
	u.metaExp = time.Now().Add(metaCacheTTL)
	u.mu.Unlock()

	return meta, nil
}

func cloneMeta(m UpstreamMeta) UpstreamMeta {
	out := m
	if m.MemberID != nil {
		out.MemberID = new(*m.MemberID)
	}
	out.Packages = slices.Clone(m.Packages)
	if out.Packages == nil {
		out.Packages = make([]UpstreamPackageInfo, 0)
	}
	return out
}

func (u *LongbridgeUpstream) Quote(ctx context.Context, symbols []string) ([]NormalizedQuote, error) {
	var resp quotev1.SecurityQuoteResponse
	if err := u.wsDo(ctx, quotev1.Command_QuerySecurityQuote, &quotev1.MultiSecurityRequest{
		Symbol: symbols,
	}, &resp); err != nil {
		return nil, err
	}
	rows := resp.GetSecuQuote()
	out := make([]NormalizedQuote, 0, len(rows))
	for _, q := range rows {
		if q == nil {
			continue
		}
		out = append(out, normalizeSecurityQuote(q))
	}
	return out, nil
}

func (u *LongbridgeUpstream) StaticInfo(ctx context.Context, symbols []string) ([]NormalizedStaticInfo, error) {
	var resp quotev1.SecurityStaticInfoResponse
	if err := u.wsDo(ctx, quotev1.Command_QuerySecurityStaticInfo, &quotev1.MultiSecurityRequest{
		Symbol: symbols,
	}, &resp); err != nil {
		return nil, err
	}
	rows := resp.GetSecuStaticInfo()
	out := make([]NormalizedStaticInfo, 0, len(rows))
	for _, info := range rows {
		if info == nil {
			continue
		}
		if info.GetBoard() != "" {
			u.candleAgg.setBoard(info.GetSymbol(), info.GetBoard())
		}
		out = append(out, NormalizedStaticInfo{
			Symbol:            info.GetSymbol(),
			Market:            MustDetectMarket(info.GetSymbol()),
			NameCn:            info.GetNameCn(),
			NameEn:            info.GetNameEn(),
			NameHk:            info.GetNameHk(),
			Exchange:          info.GetExchange(),
			Currency:          info.GetCurrency(),
			LotSize:           info.GetLotSize(),
			TotalShares:       info.GetTotalShares(),
			CirculatingShares: info.GetCirculatingShares(),
			HkShares:          info.GetHkShares(),
			Eps:               parseOptFloat(info.GetEps()),
			EpsTtm:            parseOptFloat(info.GetEpsTtm()),
			Bps:               parseOptFloat(info.GetBps()),
			DividendYield:     parseOptFloat(info.GetDividendYield()),
			Board:             info.GetBoard(),
		})
	}
	return out, nil
}

func (u *LongbridgeUpstream) Candlesticks(ctx context.Context, symbol string, period PeriodKey, count int, adjust AdjustMode, session SessionMode) ([]NormalizedCandlestick, error) {
	p, ok := periodToProto[period]
	if !ok {
		return nil, NewHubError(400, "INVALID_PERIOD", fmt.Sprintf("Unsupported period %q", period))
	}
	adj := quotev1.AdjustType_NO_ADJUST
	if adjust == AdjustForward {
		adj = quotev1.AdjustType_FORWARD_ADJUST
	}
	var resp quotev1.SecurityCandlestickResponse
	if err := u.wsDo(ctx, quotev1.Command_QueryCandlestick, &quotev1.SecurityCandlestickRequest{
		Symbol:       symbol,
		Period:       p,
		Count:        int32(count),
		AdjustType:   adj,
		TradeSession: tradeSessionProto(session),
	}, &resp); err != nil {
		return nil, err
	}
	return normalizeCandlesticks(resp.GetCandlesticks()), nil
}

func (u *LongbridgeUpstream) HistoryCandlesticksByDate(ctx context.Context, symbol string, period PeriodKey, adjust AdjustMode, start, end string, session SessionMode) ([]NormalizedCandlestick, error) {
	p, ok := periodToProto[period]
	if !ok {
		return nil, NewHubError(400, "INVALID_PERIOD", fmt.Sprintf("Unsupported period %q", period))
	}
	adj := quotev1.AdjustType_NO_ADJUST
	if adjust == AdjustForward {
		adj = quotev1.AdjustType_FORWARD_ADJUST
	}
	var resp quotev1.SecurityCandlestickResponse
	if err := u.wsDo(ctx, quotev1.Command_QueryHistoryCandlestick, &quotev1.SecurityHistoryCandlestickRequest{
		Symbol:     symbol,
		Period:     p,
		AdjustType: adj,
		QueryType:  quotev1.HistoryCandlestickQueryType_QUERY_BY_DATE,
		DateRequest: &quotev1.SecurityHistoryCandlestickRequest_DateQuery{
			StartDate: strings.ReplaceAll(start, "-", ""),
			EndDate:   strings.ReplaceAll(end, "-", ""),
		},
		TradeSession: tradeSessionProto(session),
	}, &resp); err != nil {
		return nil, err
	}
	return normalizeCandlesticks(resp.GetCandlesticks()), nil
}

func (u *LongbridgeUpstream) HistoryCandlesticksByOffset(ctx context.Context, symbol string, period PeriodKey, adjust AdjustMode, forward bool, datetime string, count int, session SessionMode) ([]NormalizedCandlestick, error) {
	p, ok := periodToProto[period]
	if !ok {
		return nil, NewHubError(400, "INVALID_PERIOD", fmt.Sprintf("Unsupported period %q", period))
	}
	adj := quotev1.AdjustType_NO_ADJUST
	if adjust == AdjustForward {
		adj = quotev1.AdjustType_FORWARD_ADJUST
	}
	dir := quotev1.Direction_BACKWARD
	if forward {
		dir = quotev1.Direction_FORWARD
	}
	dateCompact, minuteCompact := compactDateAndMinute(datetime)
	var resp quotev1.SecurityCandlestickResponse
	if err := u.wsDo(ctx, quotev1.Command_QueryHistoryCandlestick, &quotev1.SecurityHistoryCandlestickRequest{
		Symbol:     symbol,
		Period:     p,
		AdjustType: adj,
		QueryType:  quotev1.HistoryCandlestickQueryType_QUERY_BY_OFFSET,
		OffsetRequest: &quotev1.SecurityHistoryCandlestickRequest_OffsetQuery{
			Direction: dir,
			Date:      dateCompact,
			Minute:    minuteCompact,
			Count:     int32(count),
		},
		TradeSession: tradeSessionProto(session),
	}, &resp); err != nil {
		return nil, err
	}
	return normalizeCandlesticks(resp.GetCandlesticks()), nil
}

func (u *LongbridgeUpstream) Depth(ctx context.Context, symbol string) (NormalizedDepth, error) {
	var resp quotev1.SecurityDepthResponse
	if err := u.wsDo(ctx, quotev1.Command_QueryDepth, &quotev1.SecurityRequest{
		Symbol: symbol,
	}, &resp); err != nil {
		return NormalizedDepth{}, err
	}
	return NormalizedDepth{
		Symbol:    symbol,
		Market:    MustDetectMarket(symbol),
		Asks:      normalizeDepthSide(resp.GetAsk()),
		Bids:      normalizeDepthSide(resp.GetBid()),
		Timestamp: nowISOUTC(),
	}, nil
}

func (u *LongbridgeUpstream) Trades(ctx context.Context, symbol string, count int) ([]NormalizedTrade, error) {
	var resp quotev1.SecurityTradeResponse
	if err := u.wsDo(ctx, quotev1.Command_QueryTrade, &quotev1.SecurityTradeRequest{
		Symbol: symbol,
		Count:  int32(count),
	}, &resp); err != nil {
		return nil, err
	}
	return normalizeTrades(resp.GetTrades()), nil
}

func (u *LongbridgeUpstream) Intraday(ctx context.Context, symbol string, session SessionMode) ([]NormalizedIntradayLine, error) {
	var resp quotev1.SecurityIntradayResponse
	if err := u.wsDo(ctx, quotev1.Command_QueryIntraday, &quotev1.SecurityIntradayRequest{
		Symbol:       symbol,
		TradeSession: tradeSessionProto(session),
	}, &resp); err != nil {
		return nil, err
	}
	rows := resp.GetLines()
	out := make([]NormalizedIntradayLine, 0, len(rows))
	for _, line := range rows {
		if line == nil {
			continue
		}
		ts := line.GetTimestamp()
		out = append(out, NormalizedIntradayLine{
			Time:      ts,
			Timestamp: unixToISOUTC(ts),
			Price:     parseReqFloat(line.GetPrice()),
			Volume:    line.GetVolume(),
			Turnover:  parseOptFloat(line.GetTurnover()),
			AvgPrice:  parseOptFloat(line.GetAvgPrice()),
		})
	}
	return out, nil
}

func (u *LongbridgeUpstream) CalcIndexes(ctx context.Context, symbols []string, indexes []CalcIndexKey) ([]NormalizedCalcIndex, error) {
	reqIndexes := make([]quotev1.CalcIndex, 0, len(indexes))
	wanted := make(map[CalcIndexKey]bool, len(indexes))
	for _, k := range indexes {
		if idx, ok := calcIndexToProto[k]; ok {
			reqIndexes = append(reqIndexes, idx)
			wanted[k] = true
		}
	}
	var resp quotev1.SecurityCalcQuoteResponse
	if err := u.wsDo(ctx, quotev1.Command_QuerySecurityCalcIndex, &quotev1.SecurityCalcQuoteRequest{
		Symbols:   symbols,
		CalcIndex: reqIndexes,
	}, &resp); err != nil {
		return nil, err
	}
	rows := resp.GetSecurityCalcIndex()
	out := make([]NormalizedCalcIndex, 0, len(rows))
	for _, item := range rows {
		if item == nil {
			continue
		}
		res := NormalizedCalcIndex{
			Symbol: item.GetSymbol(),
			Market: MustDetectMarket(item.GetSymbol()),
		}
		if wanted[CalcLastDone] {
			res.LastDone = parseOptFloat(item.GetLastDone())
		}
		if wanted[CalcChangeValue] {
			res.ChangeValue = parseOptFloat(item.GetChangeVal())
		}
		if wanted[CalcChangeRate] {
			res.ChangeRate = parseOptFloat(item.GetChangeRate())
		}
		if wanted[CalcVolume] {
			res.Volume = new(item.GetVolume())
		}
		if wanted[CalcTurnover] {
			res.Turnover = parseOptFloat(item.GetTurnover())
		}
		if wanted[CalcYtdChangeRate] {
			res.YtdChangeRate = parseOptFloat(item.GetYtdChangeRate())
		}
		if wanted[CalcTurnoverRate] {
			res.TurnoverRate = parseOptFloat(item.GetTurnoverRate())
		}
		if wanted[CalcTotalMarketValue] {
			res.TotalMarketValue = parseOptFloat(item.GetTotalMarketValue())
		}
		if wanted[CalcCapitalFlow] {
			res.CapitalFlow = parseOptFloat(item.GetCapitalFlow())
		}
		if wanted[CalcAmplitude] {
			res.Amplitude = parseOptFloat(item.GetAmplitude())
		}
		if wanted[CalcVolumeRatio] {
			res.VolumeRatio = parseOptFloat(item.GetVolumeRatio())
		}
		if wanted[CalcPeTtmRatio] {
			res.PeTtmRatio = parseOptFloat(item.GetPeTtmRatio())
		}
		if wanted[CalcPbRatio] {
			res.PbRatio = parseOptFloat(item.GetPbRatio())
		}
		if wanted[CalcDividendRatioTtm] {
			res.DividendRatioTtm = parseOptFloat(item.GetDividendRatioTtm())
		}
		if wanted[CalcFiveDayChangeRate] {
			res.FiveDayChangeRate = parseOptFloat(item.GetFiveDayChangeRate())
		}
		if wanted[CalcTenDayChangeRate] {
			res.TenDayChangeRate = parseOptFloat(item.GetTenDayChangeRate())
		}
		if wanted[CalcHalfYearChangeRate] {
			res.HalfYearChangeRate = parseOptFloat(item.GetHalfYearChangeRate())
		}
		if wanted[CalcFiveMinutesChangeRate] {
			res.FiveMinutesChangeRate = parseOptFloat(item.GetFiveMinutesChangeRate())
		}
		out = append(out, res)
	}
	return out, nil
}

func (u *LongbridgeUpstream) TradingSession(ctx context.Context) ([]NormalizedTradingSession, error) {
	var resp quotev1.MarketTradePeriodResponse
	if err := u.wsDo(ctx, quotev1.Command_QueryMarketTradePeriod, nil, &resp); err != nil {
		return nil, err
	}
	items := resp.GetMarketTradeSession()
	out := make([]NormalizedTradingSession, 0, len(items))
	for _, item := range items {
		if item == nil {
			continue
		}
		periods := item.GetTradeSession()
		sessions := make([]NormalizedTradingSessionPeriod, 0, len(periods))
		for _, p := range periods {
			if p == nil {
				continue
			}
			sessions = append(sessions, NormalizedTradingSessionPeriod{
				BeginTime:    formatIntTimeHHMM(p.GetBegTime()),
				EndTime:      formatIntTimeHHMM(p.GetEndTime()),
				TradeSession: mapProtoTradeSession(p.GetTradeSession()),
			})
		}
		out = append(out, NormalizedTradingSession{
			Market:   normalizeSessionMarketName(item.GetMarket()),
			Sessions: sessions,
		})
	}
	return out, nil
}

func (u *LongbridgeUpstream) TradingDays(ctx context.Context, market MarketCode, begin, end string) (NormalizedTradingDays, error) {
	var resp quotev1.MarketTradeDayResponse
	if err := u.wsDo(ctx, quotev1.Command_QueryMarketTradeDay, &quotev1.MarketTradeDayRequest{
		Market: string(market),
		BegDay: strings.ReplaceAll(begin, "-", ""),
		EndDay: strings.ReplaceAll(end, "-", ""),
	}, &resp); err != nil {
		return NormalizedTradingDays{}, err
	}
	tradingDays := make([]string, 0, len(resp.GetTradeDay()))
	for _, d := range resp.GetTradeDay() {
		tradingDays = append(tradingDays, formatCompactDate(d))
	}
	halfTradingDays := make([]string, 0, len(resp.GetHalfTradeDay()))
	for _, d := range resp.GetHalfTradeDay() {
		halfTradingDays = append(halfTradingDays, formatCompactDate(d))
	}
	return NormalizedTradingDays{
		Market:          market,
		TradingDays:     tradingDays,
		HalfTradingDays: halfTradingDays,
	}, nil
}

func (u *LongbridgeUpstream) removeDirectSubsLocked(symbols []string, ch SubscribeChannel) {
	for _, sym := range symbols {
		chMap := u.directSubs[sym]
		if chMap == nil {
			continue
		}
		delete(chMap, ch)
		if len(chMap) == 0 {
			delete(u.directSubs, sym)
		}
	}
}

func (u *LongbridgeUpstream) Subscribe(ctx context.Context, symbols []string, channels []SubscribeChannel) error {
	type committedChannel struct {
		ch          SubscribeChannel
		addedDirect []string
		wired       []string
	}
	type undoWire struct {
		ch      SubscribeChannel
		symbols []string
	}

	committed := make([]committedChannel, 0, len(channels))
	for _, ch := range channels {
		var toWire []string
		var addedDirect []string

		u.subMu.Lock()
		for _, sym := range symbols {
			wasActive := u.isChannelActiveLocked(sym, ch)
			chMap, ok := u.directSubs[sym]
			if !ok {
				chMap = make(map[SubscribeChannel]bool)
				u.directSubs[sym] = chMap
			}
			if !chMap[ch] {
				chMap[ch] = true
				addedDirect = append(addedDirect, sym)
			}
			if !wasActive {
				toWire = append(toWire, sym)
			}
		}
		u.subMu.Unlock()

		if len(toWire) > 0 {
			if err := u.wsDo(ctx, quotev1.Command_Subscribe, &quotev1.SubscribeRequest{
				Symbol:      toWire,
				SubType:     []quotev1.SubType{channelToProto[ch]},
				IsFirstPush: true,
			}, nil); err != nil {
				var toUndo []undoWire
				u.subMu.Lock()
				u.removeDirectSubsLocked(addedDirect, ch)
				for i := len(committed) - 1; i >= 0; i-- {
					prev := committed[i]
					u.removeDirectSubsLocked(prev.addedDirect, prev.ch)
					var syms []string
					for _, sym := range prev.wired {
						if !u.isChannelActiveLocked(sym, prev.ch) {
							syms = append(syms, sym)
						}
					}
					if len(syms) > 0 {
						toUndo = append(toUndo, undoWire{ch: prev.ch, symbols: syms})
					}
				}
				u.subMu.Unlock()

				if len(toUndo) > 0 {
					rollbackCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					for _, undo := range toUndo {
						_ = u.wsDo(rollbackCtx, quotev1.Command_Unsubscribe, &quotev1.UnsubscribeRequest{
							Symbol:   undo.symbols,
							SubType:  []quotev1.SubType{channelToProto[undo.ch]},
							UnsubAll: false,
						}, nil)
					}
					cancel()
				}
				return err
			}
		}
		committed = append(committed, committedChannel{
			ch:          ch,
			addedDirect: addedDirect,
			wired:       toWire,
		})
	}
	return nil
}

func (u *LongbridgeUpstream) Unsubscribe(ctx context.Context, symbols []string, channels []SubscribeChannel) error {
	toWireByCh := make(map[SubscribeChannel][]string)

	u.subMu.Lock()
	for _, ch := range channels {
		for _, sym := range symbols {
			if chMap := u.directSubs[sym]; chMap != nil {
				delete(chMap, ch)
				if len(chMap) == 0 {
					delete(u.directSubs, sym)
				}
			}
			if !u.isChannelActiveLocked(sym, ch) {
				toWireByCh[ch] = append(toWireByCh[ch], sym)
			}
		}
	}
	u.subMu.Unlock()

	for _, ch := range channels {
		syms := toWireByCh[ch]
		if len(syms) == 0 {
			continue
		}
		if err := u.wsDo(ctx, quotev1.Command_Unsubscribe, &quotev1.UnsubscribeRequest{
			Symbol:   syms,
			SubType:  []quotev1.SubType{channelToProto[ch]},
			UnsubAll: false,
		}, nil); err != nil {
			return err
		}
	}
	return nil
}

func (u *LongbridgeUpstream) SubscribeCandlesticks(ctx context.Context, symbol string, period PeriodKey, session SessionMode) ([]NormalizedCandlestick, error) {
	board, err := u.ensureBoard(ctx, symbol)
	if err != nil {
		return nil, err
	}
	market := MustDetectMarket(symbol)
	if !u.candleAgg.hasHalfDays(market) {
		_ = u.refreshHalfDays(ctx, market)
	}

	initial, err := u.Candlesticks(ctx, symbol, period, 1000, AdjustNone, session)
	if err != nil {
		return nil, err
	}

	bars := u.candleAgg.subscribeSeries(symbol, market, period, session, board, initial)

	needSub := make([]quotev1.SubType, 0, 2)
	u.subMu.Lock()
	alreadyQuote := u.isChannelActiveLocked(symbol, ChannelQuote)
	alreadyTrades := u.isChannelActiveLocked(symbol, ChannelTrades)
	u.candleBacking[symbol] = true
	if !alreadyQuote {
		needSub = append(needSub, quotev1.SubType_QUOTE)
	}
	if !alreadyTrades {
		needSub = append(needSub, quotev1.SubType_TRADE)
	}
	u.subMu.Unlock()

	if len(needSub) > 0 {
		if err := u.wsDo(ctx, quotev1.Command_Subscribe, &quotev1.SubscribeRequest{
			Symbol:      []string{symbol},
			SubType:     needSub,
			IsFirstPush: true,
		}, nil); err != nil {
			still := u.candleAgg.unsubscribeSeries(symbol, period)
			if !still {
				u.subMu.Lock()
				delete(u.candleBacking, symbol)
				u.subMu.Unlock()
			}
			return nil, err
		}
	}

	return bars, nil
}

func (u *LongbridgeUpstream) UnsubscribeCandlesticks(ctx context.Context, symbol string, period PeriodKey) error {
	stillNeeds := u.candleAgg.unsubscribeSeries(symbol, period)
	if stillNeeds {
		return nil
	}

	toUnsub := make([]quotev1.SubType, 0, 2)
	u.subMu.Lock()
	delete(u.candleBacking, symbol)
	if !u.isChannelActiveLocked(symbol, ChannelQuote) {
		toUnsub = append(toUnsub, quotev1.SubType_QUOTE)
	}
	if !u.isChannelActiveLocked(symbol, ChannelTrades) {
		toUnsub = append(toUnsub, quotev1.SubType_TRADE)
	}
	u.subMu.Unlock()

	if len(toUnsub) == 0 {
		return nil
	}
	return u.wsDo(ctx, quotev1.Command_Unsubscribe, &quotev1.UnsubscribeRequest{
		Symbol:   []string{symbol},
		SubType:  toUnsub,
		UnsubAll: false,
	}, nil)
}

func (u *LongbridgeUpstream) isChannelActiveLocked(symbol string, ch SubscribeChannel) bool {
	if chMap := u.directSubs[symbol]; chMap != nil && chMap[ch] {
		return true
	}
	if u.candleBacking[symbol] && (ch == ChannelQuote || ch == ChannelTrades) {
		return true
	}
	return false
}

func (u *LongbridgeUpstream) ensureBoard(ctx context.Context, symbol string) (string, error) {
	if b, ok := u.candleAgg.getBoard(symbol); ok {
		return b, nil
	}
	infos, err := u.StaticInfo(ctx, []string{symbol})
	if err != nil {
		return "", err
	}
	if len(infos) == 0 {
		return "", NewHubError(404, "SYMBOL_NOT_FOUND", fmt.Sprintf("Unknown security symbol %q", symbol))
	}
	b := cmp.Or(infos[0].Board, "Unknown")
	u.candleAgg.setBoard(symbol, b)
	return b, nil
}

func (u *LongbridgeUpstream) refreshHalfDays(ctx context.Context, market MarketCode) error {
	now := time.Now().UTC()
	begin := now.AddDate(0, 0, -5).Format("2006-01-02")
	end := now.AddDate(0, 0, 30).Format("2006-01-02")
	days, err := u.TradingDays(ctx, market, begin, end)
	if err != nil {
		return err
	}
	u.candleAgg.setHalfDays(market, days.HalfTradingDays)
	return nil
}

func (u *LongbridgeUpstream) resubscribeAll() {
	type maskGroup struct {
		subTypes []quotev1.SubType
		symbols  []string
	}
	groups := make(map[uint8]*maskGroup)

	u.subMu.Lock()
	allSymbols := make(map[string]struct{})
	for sym := range u.directSubs {
		allSymbols[sym] = struct{}{}
	}
	for sym := range u.candleBacking {
		allSymbols[sym] = struct{}{}
	}
	for sym := range allSymbols {
		var mask uint8
		var subs []quotev1.SubType
		if u.isChannelActiveLocked(sym, ChannelQuote) {
			mask |= 1
			subs = append(subs, quotev1.SubType_QUOTE)
		}
		if u.isChannelActiveLocked(sym, ChannelDepth) {
			mask |= 2
			subs = append(subs, quotev1.SubType_DEPTH)
		}
		if u.isChannelActiveLocked(sym, ChannelBrokers) {
			mask |= 4
			subs = append(subs, quotev1.SubType_BROKERS)
		}
		if u.isChannelActiveLocked(sym, ChannelTrades) {
			mask |= 8
			subs = append(subs, quotev1.SubType_TRADE)
		}
		if mask == 0 {
			continue
		}
		g, ok := groups[mask]
		if !ok {
			g = &maskGroup{subTypes: subs}
			groups[mask] = g
		}
		g.symbols = append(g.symbols, sym)
	}
	u.subMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for _, g := range groups {
		_ = u.wsDo(ctx, quotev1.Command_Subscribe, &quotev1.SubscribeRequest{
			Symbol:      g.symbols,
			SubType:     g.subTypes,
			IsFirstPush: false,
		}, nil)
	}
}

func (u *LongbridgeUpstream) enqueuePush(cmd uint32, p *protocol.Packet) {
	if p == nil {
		return
	}
	select {
	case u.pushCh <- incomingPush{cmd: cmd, packet: p}:
	case <-u.pushStop:
	default:
		// Drop oldest/overflow only if channel completely saturated.
	}
}

func (u *LongbridgeUpstream) runPushWorker() {
	for {
		select {
		case <-u.pushStop:
			return
		case item := <-u.pushCh:
			u.handlePushPacket(item)
		}
	}
}

func (u *LongbridgeUpstream) handlePushPacket(item incomingPush) {
	u.mu.RLock()
	listeners := u.listeners
	u.mu.RUnlock()

	switch quotev1.Command(item.cmd) {
	case quotev1.Command_PushQuoteData:
		var pb quotev1.PushQuote
		if err := item.packet.Unmarshal(&pb); err != nil {
			return
		}
		if pb.GetTag() == quotev1.PushQuoteTag_Eod {
			return
		}
		symbol := pb.GetSymbol()
		market := MustDetectMarket(symbol)
		pq := u.mergeAndNormalizePushQuote(symbol, market, &pb)

		if u.candleAgg.hasSymbol(symbol) {
			if !u.candleAgg.hasHalfDays(market) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = u.refreshHalfDays(ctx, market)
				cancel()
			}
			events := u.candleAgg.onQuote(pq)
			if listeners.OnCandlestick != nil {
				for _, ev := range events {
					listeners.OnCandlestick(ev)
				}
			}
		}

		if listeners.OnQuote != nil && u.isDirectSubscribed(symbol, ChannelQuote) {
			listeners.OnQuote(pq)
		}

	case quotev1.Command_PushTradeData:
		var pb quotev1.PushTrade
		if err := item.packet.Unmarshal(&pb); err != nil {
			return
		}
		symbol := pb.GetSymbol()
		market := MustDetectMarket(symbol)
		trades := normalizeTrades(pb.GetTrade())

		if u.candleAgg.hasSymbol(symbol) && len(trades) > 0 {
			if !u.candleAgg.hasHalfDays(market) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = u.refreshHalfDays(ctx, market)
				cancel()
			}
			events := u.candleAgg.onTrades(symbol, market, trades)
			if listeners.OnCandlestick != nil {
				for _, ev := range events {
					listeners.OnCandlestick(ev)
				}
			}
		}

		if listeners.OnTrades != nil && u.isDirectSubscribed(symbol, ChannelTrades) {
			listeners.OnTrades(symbol, trades)
		}

	case quotev1.Command_PushDepthData:
		var pb quotev1.PushDepth
		if err := item.packet.Unmarshal(&pb); err != nil {
			return
		}
		symbol := pb.GetSymbol()
		if listeners.OnDepth != nil && u.isDirectSubscribed(symbol, ChannelDepth) {
			listeners.OnDepth(NormalizedDepth{
				Symbol:    symbol,
				Market:    MustDetectMarket(symbol),
				Asks:      normalizeDepthSide(pb.GetAsk()),
				Bids:      normalizeDepthSide(pb.GetBid()),
				Timestamp: nowISOUTC(),
			})
		}

	case quotev1.Command_PushBrokersData:
		var pb quotev1.PushBrokers
		if err := item.packet.Unmarshal(&pb); err != nil {
			return
		}
		symbol := pb.GetSymbol()
		if listeners.OnBrokers != nil && u.isDirectSubscribed(symbol, ChannelBrokers) {
			listeners.OnBrokers(NormalizedBrokers{
				Symbol:     symbol,
				Market:     MustDetectMarket(symbol),
				AskBrokers: normalizeBrokerSide(pb.GetAskBrokers()),
				BidBrokers: normalizeBrokerSide(pb.GetBidBrokers()),
				Timestamp:  nowISOUTC(),
			})
		}
	}
}

func (u *LongbridgeUpstream) isDirectSubscribed(symbol string, ch SubscribeChannel) bool {
	u.subMu.Lock()
	defer u.subMu.Unlock()
	m := u.directSubs[symbol]
	return m != nil && m[ch]
}

func (u *LongbridgeUpstream) mergeAndNormalizePushQuote(symbol string, market MarketCode, pb *quotev1.PushQuote) NormalizedPushQuote {
	u.pushStateMu.Lock()
	st, ok := u.pushQuoteStates[symbol]
	if !ok {
		st = &pushQuoteState{}
		u.pushQuoteStates[symbol] = st
	}
	if !isEmptyOrZeroDecimalStr(pb.GetLastDone()) {
		st.lastDone = pb.GetLastDone()
	}
	if !isEmptyOrZeroDecimalStr(pb.GetOpen()) {
		st.open = pb.GetOpen()
	}
	if !isEmptyOrZeroDecimalStr(pb.GetHigh()) {
		st.high = pb.GetHigh()
	}
	if !isEmptyOrZeroDecimalStr(pb.GetLow()) {
		st.low = pb.GetLow()
	}
	if pb.GetVolume() != 0 {
		st.volume = pb.GetVolume()
	}
	if !isEmptyOrZeroDecimalStr(pb.GetTurnover()) {
		st.turnover = pb.GetTurnover()
	}
	lastDoneStr := cmp.Or(pb.GetLastDone(), st.lastDone)
	openStr := cmp.Or(pb.GetOpen(), st.open)
	highStr := cmp.Or(pb.GetHigh(), st.high)
	lowStr := cmp.Or(pb.GetLow(), st.low)
	vol := pb.GetVolume()
	if vol == 0 {
		vol = st.volume
	}
	turnStr := cmp.Or(pb.GetTurnover(), st.turnover)
	u.pushStateMu.Unlock()

	ts := pb.GetTimestamp()
	return NormalizedPushQuote{
		Symbol:          symbol,
		Market:          market,
		LastDone:        parseOptFloat(lastDoneStr),
		Open:            parseOptFloat(openStr),
		High:            parseOptFloat(highStr),
		Low:             parseOptFloat(lowStr),
		Timestamp:       unixToISOUTC(ts),
		Time:            ts,
		Volume:          vol,
		Turnover:        parseOptFloat(turnStr),
		TradeStatus:     mapTradeStatus(pb.GetTradeStatus()),
		TradeSession:    mapProtoTradeSession(pb.GetTradeSession()),
		CurrentVolume:   pb.GetCurrentVolume(),
		CurrentTurnover: parseOptFloat(pb.GetCurrentTurnover()),
	}
}

// MapLongbridgeError converts protocol/HTTP SDK errors to HubError with upstream code isolation.
func MapLongbridgeError(err error) *HubError {
	if hubErr, ok := errors.AsType[*HubError](err); ok {
		return hubErr
	}

	var upstreamCode *int
	if lbErr, ok := errors.AsType[*protocol.LBError](err); ok && lbErr.Code != 0 {
		upstreamCode = new(int(lbErr.Code))
	} else if apiErr, ok := errors.AsType[*lbhttp.ApiError](err); ok && apiErr.Code != 0 {
		upstreamCode = new(apiErr.Code)
	}

	msg := err.Error()
	if upstreamCode == nil {
		if m := upstreamCodeRe.FindStringSubmatch(msg); len(m) == 2 {
			if n, convErr := strconv.Atoi(m[1]); convErr == nil {
				upstreamCode = new(n)
			}
		}
	}

	var mapped *HubError
	if upstreamCode != nil {
		switch *upstreamCode {
		case 301600, 301603:
			mapped = NewUpstreamHubError(404, "SYMBOL_NOT_FOUND", msg, *upstreamCode)
		case 301604:
			mapped = NewUpstreamHubError(403, "QUOTE_PERMISSION_DENIED", msg, *upstreamCode)
		case 301606:
			mapped = NewUpstreamHubError(429, "UPSTREAM_RATE_LIMITED", msg, *upstreamCode)
		case 301607:
			mapped = NewUpstreamHubError(503, "HISTORY_QUOTA_EXCEEDED", msg, *upstreamCode)
		default:
			mapped = NewUpstreamHubError(502, "UPSTREAM_ERROR", msg, *upstreamCode)
		}
	} else {
		mapped = NewHubError(502, "UPSTREAM_ERROR", msg)
	}
	mapped.cause = err
	return mapped
}

func isEmptyOrZeroDecimalStr(s string) bool {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" || trimmed == "0" || trimmed == "0.0" || trimmed == "0.00" {
		return true
	}
	f, err := strconv.ParseFloat(trimmed, 64)
	return err != nil || f == 0
}

func parseOptFloat(raw string) *float64 {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	f, err := strconv.ParseFloat(trimmed, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return nil
	}
	return new(f)
}

func parseReqFloat(raw string) float64 {
	if p := parseOptFloat(raw); p != nil {
		return *p
	}
	return 0
}

func unixToISOUTC(sec int64) string {
	return time.Unix(sec, 0).UTC().Format("2006-01-02T15:04:05.000Z")
}

func nowISOUTC() string {
	return time.Now().UTC().Format("2006-01-02T15:04:05.000Z")
}

func tradeSessionProto(session SessionMode) int32 {
	if session == SessionAll {
		return 100
	}
	return 0
}

func mapProtoTradeSession(ts quotev1.TradeSession) TradeSessionName {
	switch ts {
	case quotev1.TradeSession_PRE_TRADE:
		return TradeSessionPre
	case quotev1.TradeSession_POST_TRADE:
		return TradeSessionPost
	case quotev1.TradeSession_OVERNIGHT_TRADE:
		return TradeSessionOvernight
	default:
		return TradeSessionIntraday
	}
}

func mapTradeStatus(st quotev1.TradeStatus) string {
	if label, ok := tradeStatusLabels[st]; ok {
		return label
	}
	return strconv.Itoa(int(st))
}

func mapTradeDirection(dir int32) string {
	switch dir {
	case 1:
		return "Down"
	case 2:
		return "Up"
	default:
		return "Neutral"
	}
}

func normalizePrePost(q *quotev1.PrePostQuote) *NormalizedPrePostQuote {
	if q == nil {
		return nil
	}
	ts := q.GetTimestamp()
	iso := unixToISOUTC(ts)
	return &NormalizedPrePostQuote{
		LastDone:  parseOptFloat(q.GetLastDone()),
		Timestamp: new(iso),
		Time:      new(ts),
		Volume:    q.GetVolume(),
		Turnover:  parseOptFloat(q.GetTurnover()),
		High:      parseOptFloat(q.GetHigh()),
		Low:       parseOptFloat(q.GetLow()),
		PrevClose: parseOptFloat(q.GetPrevClose()),
	}
}

func normalizeSecurityQuote(q *quotev1.SecurityQuote) NormalizedQuote {
	ts := q.GetTimestamp()
	return NormalizedQuote{
		Symbol:          q.GetSymbol(),
		Market:          MustDetectMarket(q.GetSymbol()),
		LastDone:        parseOptFloat(q.GetLastDone()),
		PrevClose:       parseOptFloat(q.GetPrevClose()),
		Open:            parseOptFloat(q.GetOpen()),
		High:            parseOptFloat(q.GetHigh()),
		Low:             parseOptFloat(q.GetLow()),
		Timestamp:       unixToISOUTC(ts),
		Time:            ts,
		Volume:          q.GetVolume(),
		Turnover:        parseOptFloat(q.GetTurnover()),
		TradeStatus:     mapTradeStatus(q.GetTradeStatus()),
		PreMarketQuote:  normalizePrePost(q.GetPreMarketQuote()),
		PostMarketQuote: normalizePrePost(q.GetPostMarketQuote()),
		OvernightQuote:  normalizePrePost(q.GetOverNightQuote()),
	}
}

func normalizeCandlesticks(rows []*quotev1.Candlestick) []NormalizedCandlestick {
	out := make([]NormalizedCandlestick, 0, len(rows))
	for _, c := range rows {
		if c == nil {
			continue
		}
		ts := c.GetTimestamp()
		out = append(out, NormalizedCandlestick{
			Time:      ts,
			Timestamp: unixToISOUTC(ts),
			Open:      parseReqFloat(c.GetOpen()),
			High:      parseReqFloat(c.GetHigh()),
			Low:       parseReqFloat(c.GetLow()),
			Close:     parseReqFloat(c.GetClose()),
			Volume:    c.GetVolume(),
			Turnover:  parseOptFloat(c.GetTurnover()),
			Session:   mapProtoTradeSession(c.GetTradeSession()),
		})
	}
	return out
}

func normalizeDepthSide(rows []*quotev1.Depth) []NormalizedDepthLevel {
	out := make([]NormalizedDepthLevel, 0, len(rows))
	for _, lvl := range rows {
		if lvl == nil {
			continue
		}
		out = append(out, NormalizedDepthLevel{
			Position: lvl.GetPosition(),
			Price:    parseOptFloat(lvl.GetPrice()),
			Volume:   lvl.GetVolume(),
			OrderNum: lvl.GetOrderNum(),
		})
	}
	return out
}

func normalizeBrokerSide(rows []*quotev1.Brokers) []NormalizedBrokerLevel {
	out := make([]NormalizedBrokerLevel, 0, len(rows))
	for _, b := range rows {
		if b == nil {
			continue
		}
		ids := slices.Clone(b.GetBrokerIds())
		if ids == nil {
			ids = make([]int32, 0)
		}
		out = append(out, NormalizedBrokerLevel{
			Position:  b.GetPosition(),
			BrokerIds: ids,
		})
	}
	return out
}

func normalizeTrades(rows []*quotev1.Trade) []NormalizedTrade {
	out := make([]NormalizedTrade, 0, len(rows))
	for _, t := range rows {
		if t == nil {
			continue
		}
		ts := t.GetTimestamp()
		out = append(out, NormalizedTrade{
			Price:        parseReqFloat(t.GetPrice()),
			Volume:       t.GetVolume(),
			Timestamp:    unixToISOUTC(ts),
			Time:         ts,
			TradeType:    t.GetTradeType(),
			Direction:    mapTradeDirection(t.GetDirection()),
			TradeSession: mapProtoTradeSession(t.GetTradeSession()),
		})
	}
	return out
}

func compactDateAndMinute(datetimeStr string) (string, string) {
	if datetimeStr == "" {
		return "", ""
	}
	dateCompact := strings.ReplaceAll(datetimeStr[:10], "-", "")
	minuteCompact := "0000"
	if len(datetimeStr) >= 16 {
		hhmm := strings.ReplaceAll(datetimeStr[11:16], ":", "")
		if len(hhmm) == 4 {
			minuteCompact = hhmm
		}
	}
	return dateCompact, minuteCompact
}

func formatCompactDate(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if len(trimmed) == 8 && !strings.Contains(trimmed, "-") {
		return trimmed[0:4] + "-" + trimmed[4:6] + "-" + trimmed[6:8]
	}
	return trimmed
}

func formatIntTimeHHMM(val int32) string {
	hh := (val / 100) % 100
	mm := val % 100
	return fmt.Sprintf("%02d:%02d:00", hh, mm)
}

func normalizeSessionMarketName(raw string) string {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "US":
		return "US"
	case "HK":
		return "HK"
	case "CN":
		return "CN"
	case "SG":
		return "SG"
	case "CRYPTO":
		return "Crypto"
	default:
		if raw == "" {
			return "Unknown"
		}
		return raw
	}
}
