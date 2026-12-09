package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/owner"
	"github.com/longbridge/openapi-go/config"
	sdkhttp "github.com/longbridge/openapi-go/http"
	"github.com/longbridge/openapi-go/longbridge"
	"github.com/longbridge/openapi-go/oauth"
	"github.com/longbridge/openapi-go/quote"
)

type tradeProbeConfig struct {
	symbol           string
	duration         time.Duration
	maxBatches       int
	observeReconnect bool
}

func parseTradeProbe(args []string) (tradeProbeConfig, error) {
	var c tradeProbeConfig
	fs := flag.NewFlagSet("trade-probe", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	allow := fs.Bool("allow-provider", false, "explicit authorization for a bounded live subscription")
	fs.StringVar(&c.symbol, "symbol", "", "canonical US symbol")
	fs.DurationVar(&c.duration, "duration", 60*time.Second, "30s to 2m")
	fs.IntVar(&c.maxBatches, "max-batches", 128, "1 to 256")
	fs.BoolVar(&c.observeReconnect, "observe-reconnect", false, "observe at most one successful SDK reconnect hook and up to 10s of subsequent callbacks")
	if e := fs.Parse(args); e != nil {
		return c, e
	}
	s, e := hub.Normalize(c.symbol)
	if !*allow || e != nil || s != c.symbol || !strings.HasSuffix(s, ".US") || fs.NArg() != 0 || c.duration < 30*time.Second || c.duration > 2*time.Minute || c.maxBatches < 1 || c.maxBatches > 256 {
		return c, hub.ErrInvalid
	}
	return c, nil
}

type probeLifecycleEvent struct {
	Kind      string `json:"kind"`
	ElapsedMS int64  `json:"elapsed_ms"`
	Phase     string `json:"phase,omitempty"`
	Batch     int    `json:"batch,omitempty"`
	Sequence  int64  `json:"sequence,omitempty"`
}
type tradeProbeReport struct {
	SDKVersion                     string                `json:"sdk_version"`
	Transport                      string                `json:"transport"`
	ObserveReconnect               bool                  `json:"observe_reconnect"`
	Timeline                       []probeLifecycleEvent `json:"timeline"`
	ReconnectHooks                 int                   `json:"reconnect_hooks"`
	ReconnectSuccesses             int                   `json:"reconnect_successes"`
	AfterReconnectHook             int                   `json:"after_reconnect_hook"`
	AfterStopCallbacks             int                   `json:"after_stop_callbacks"`
	DelayedPreACK                  int                   `json:"delayed_pre_ack"`
	CallbackBeforeHookAfterLock    int                   `json:"callback_entered_before_hook_processed_after"`
	ConnectionGenerationVerified   bool                  `json:"connection_generation_verified"`
	ReconnectHookIsPostResubscribe bool                  `json:"reconnect_hook_is_post_resubscribe"`
	SDKResubscribeFirstPush        bool                  `json:"sdk_resubscribe_first_push"`
	CloseSucceeded                 bool                  `json:"close_succeeded"`
	Mode                           string                `json:"mode"`
	Symbol                         string                `json:"symbol"`
	StopReason                     string                `json:"stop_reason"`
	SubscribeAttempted             bool                  `json:"subscribe_attempted"`
	SubscriptionACK                bool                  `json:"subscription_ack"`
	ReconnectObserved              bool                  `json:"reconnect_observed"`
	Batches                        int                   `json:"batches"`
	BeforeACK                      int                   `json:"before_ack"`
	InvalidBatches                 int                   `json:"invalid_batches"`
	TradeEntries                   int                   `json:"trade_entries_including_replays"`
	ExactReplays                   int                   `json:"exact_same_sequence_replays"`
	ConflictingSequences           int                   `json:"conflicting_sequences"`
	UnknownOlderSequences          int                   `json:"unknown_older_sequences"`
	SequenceJumps                  int                   `json:"sequence_jumps"`
	SamePayloadOtherSequence       int                   `json:"same_payload_other_sequence"`
	EqualEntriesWithinBatch        int                   `json:"equal_entries_within_batch"`
	WithinBatchTimeRegressions     int                   `json:"within_batch_time_regressions"`
	AcrossBatchTimeRegressions     int                   `json:"across_batch_time_regressions"`
	MaxEventLagMS                  int64                 `json:"max_event_lag_ms"`
	Sessions                       map[string]int        `json:"sessions"`
	RegularSaleTypes               map[string]int        `json:"regular_sale_types"`
	IdentityCertified              bool                  `json:"identity_certified"`
	CoverageCertified              bool                  `json:"coverage_certified"`
	ProductionEnabled              bool                  `json:"production_enabled"`
	RawRetained                    bool                  `json:"raw_retained"`
}
type tradeProbe struct {
	mu                    sync.Mutex
	cfg                   tradeProbeConfig
	report                tradeProbeReport
	done                  chan struct{}
	stopped               bool
	origin, ackAt, hookAt time.Time
	hook                  chan struct{}
	highest, lastEvent    int64
	bySeq                 map[int64][32]byte
	byHash                map[[32]byte]int64
}

func newTradeProbe(c tradeProbeConfig) *tradeProbe {
	return &tradeProbe{cfg: c, origin: time.Now(), hook: make(chan struct{}, 1), report: tradeProbeReport{Mode: "bounded_live_callback_diagnostic", Symbol: c.symbol, SDKVersion: "v0.33.0", Transport: "websocket", ObserveReconnect: c.observeReconnect, ReconnectHookIsPostResubscribe: true, SDKResubscribeFirstPush: true, Timeline: []probeLifecycleEvent{}, Sessions: map[string]int{}, RegularSaleTypes: map[string]int{}}, done: make(chan struct{}), bySeq: map[int64][32]byte{}, byHash: map[[32]byte]int64{}}
}
func (p *tradeProbe) recordLocked(kind, phase string, at time.Time, batch int, seq int64) {
	// At most 256 admitted batch entries plus bounded lifecycle markers.
	if len(p.report.Timeline) >= 272 {
		return
	}
	p.report.Timeline = append(p.report.Timeline, probeLifecycleEvent{Kind: kind, Phase: phase, ElapsedMS: at.Sub(p.origin).Milliseconds(), Batch: batch, Sequence: seq})
}
func (p *tradeProbe) stopLocked(reason string) {
	if !p.stopped {
		p.stopped = true
		p.report.StopReason = reason
		p.recordLocked("stop", reason, time.Now(), 0, 0)
		close(p.done)
	}
}
func (p *tradeProbe) stop(reason string) { p.mu.Lock(); defer p.mu.Unlock(); p.stopLocked(reason) }
func (p *tradeProbe) reconnect(ok bool)  { p.reconnectAt(ok, time.Now()) }
func (p *tradeProbe) reconnectAt(ok bool, at time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.report.ReconnectObserved = true
	p.report.ReconnectHooks = min(p.report.ReconnectHooks+1, 256)
	phase := "failed"
	if ok {
		phase = "success"
		p.report.ReconnectSuccesses = min(p.report.ReconnectSuccesses+1, 256)
	}
	if p.stopped {
		return
	}
	p.recordLocked("sdk_reconnect_hook", phase, at, 0, 0)
	if !p.cfg.observeReconnect {
		p.stopLocked("sdk_reconnect_observed")
		return
	}
	if !ok || !p.report.SubscriptionACK || !p.hookAt.IsZero() {
		p.stopLocked("sdk_reconnect_terminal")
		return
	}
	p.hookAt = at
	select {
	case p.hook <- struct{}{}:
	default:
	}
}
func (p *tradeProbe) attempt() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.report.SubscribeAttempted = true
	p.recordLocked("subscribe_start", "", time.Now(), 0, 0)
}
func (p *tradeProbe) ack() { p.ackAtTime(time.Now()) }
func (p *tradeProbe) ackAtTime(at time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.report.SubscriptionACK = true
	p.ackAt = at
	p.recordLocked("subscribe_return_nil", "", at, 0, 0)
}
func (p *tradeProbe) closeResult(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.report.CloseSucceeded = err == nil
	phase := "failed"
	if err == nil {
		phase = "success"
	}
	p.recordLocked("context_close_return", phase, time.Now(), 0, 0)
}

var probePrice = regexp.MustCompile(`^[0-9]+(\.[0-9]+)?$`)

func saleType(s string) string {
	if s == "" {
		return "empty"
	}
	if len(s) == 1 && strings.Contains("ABDFGHIKMPQSVWX1", s) {
		return s
	}
	return "other"
}
func (p *tradeProbe) observe(push *quote.PushTrade, now time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopped {
		p.report.AfterStopCallbacks = min(p.report.AfterStopCallbacks+1, 256)
		return
	}
	if !p.hookAt.IsZero() && now.Sub(p.hookAt) >= 10*time.Second {
		p.stopLocked("post_hook_window")
		return
	}
	p.report.Batches++
	defer func() {
		if p.report.Batches >= p.cfg.maxBatches {
			p.stopLocked("batch_limit")
		}
	}()
	phase := "after_initial_ack"
	if !p.report.SubscriptionACK || now.Before(p.ackAt) {
		phase = "before_ack"
		p.report.BeforeACK++
		if p.report.SubscriptionACK {
			p.report.DelayedPreACK++
		}
	}
	if phase != "before_ack" && !p.hookAt.IsZero() {
		if now.Before(p.hookAt) {
			phase = "entered_before_hook"
			p.report.CallbackBeforeHookAfterLock++
		} else {
			phase = "after_reconnect_hook"
			p.report.AfterReconnectHook++
		}
	}
	var seq int64
	if push != nil {
		seq = push.Sequence
	}
	p.recordLocked("trade_callback", phase, now, p.report.Batches, seq)
	if phase == "before_ack" {
		return
	}
	b, e := candidateTradeBatch(push, now)
	if e != nil || b.Symbol != p.cfg.symbol {
		p.report.InvalidBatches++
		return
	}
	for _, t := range b.Trades {
		if t.Size <= 0 || t.EventAt > b.ReceivedAt || len(t.Price) > 80 || !probePrice.MatchString(t.Price) || strings.Trim(t.Price, "0.") == "" || len(t.TradeType) > 16 {
			p.report.InvalidBatches++
			return
		}
	}
	raw, e := json.Marshal(b.Trades)
	if e != nil {
		p.report.InvalidBatches++
		return
	}
	hash := sha256.Sum256(raw)
	if old, ok := p.bySeq[b.Sequence]; ok {
		if old == hash {
			p.report.ExactReplays++
		} else {
			p.report.ConflictingSequences++
		}
	} else {
		if b.Sequence < p.highest {
			p.report.UnknownOlderSequences++
		}
		if p.highest > 0 && b.Sequence > p.highest && b.Sequence-p.highest > 1 {
			p.report.SequenceJumps++
		}
		p.highest = max(p.highest, b.Sequence)
		p.bySeq[b.Sequence] = hash
	}
	if old, ok := p.byHash[hash]; ok && old != b.Sequence {
		p.report.SamePayloadOtherSequence++
	}
	p.byHash[hash] = b.Sequence
	// These are callback observations, not proven distinct executions.
	// Identical entries may be real executions, not duplicates.
	seen := map[struct {
		At, Size             int64
		Price, Type, Session string
		Direction            int32
	}]bool{}
	var last int64
	for i, t := range b.Trades {
		key := struct {
			At, Size             int64
			Price, Type, Session string
			Direction            int32
		}{t.EventAt, t.Size, t.Price, t.TradeType, t.Session, t.Direction}
		if seen[key] {
			p.report.EqualEntriesWithinBatch++
		}
		seen[key] = true
		if i == 0 && p.lastEvent > 0 && t.EventAt < p.lastEvent {
			p.report.AcrossBatchTimeRegressions++
		}
		if i > 0 && t.EventAt < last {
			p.report.WithinBatchTimeRegressions++
		}
		last = t.EventAt
		p.report.TradeEntries++
		p.report.Sessions[t.Session]++
		if t.Session == "regular" {
			p.report.RegularSaleTypes[saleType(t.TradeType)]++
		}
		p.report.MaxEventLagMS = max(p.report.MaxEventLagMS, b.ReceivedAt-t.EventAt)
	}
	p.lastEvent = last
}
func (p *tradeProbe) write(w io.Writer) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return json.NewEncoder(w).Encode(p.report)
}

// Standalone exclusive owner command. This does not mount HTTP routes,
// read/write market.db, or start the production Hub. The SDK reconnect hook
// fires AFTER SDK resubscribe, so the report cannot promise one upstream
// request on the wire. Stop on observed reconnect; never retry ourselves.
func runTradeProbe(ctx context.Context, args []string, w io.Writer) error {
	c, e := parseTradeProbe(args)
	if e != nil {
		return fmt.Errorf("trade-probe requires -allow-provider -symbol AAPL.US [-duration 30s..2m] [-max-batches 1..256] [-observe-reconnect]: %w", e)
	}
	id := os.Getenv("LB_CLIENT_ID")
	if id == "" {
		return fmt.Errorf("set LB_CLIENT_ID")
	}
	dir := os.Getenv("LB_HUB_DATA")
	if dir == "" {
		base, e := os.UserConfigDir()
		if e != nil {
			return e
		}
		dir = filepath.Join(base, "longbridge-hub-v3")
	}
	lock, e := owner.Acquire(dir)
	if e != nil {
		return fmt.Errorf("cannot acquire owner lock: %w", e)
	}
	defer lock.Release()
	listener, e := net.Listen("tcp4", "127.0.0.1:44131")
	if e != nil {
		return fmt.Errorf("cannot reserve V3 loopback port: %w", e)
	}
	defer listener.Close()
	proxy, e := readUpstreamProxy(os.Getenv)
	if e != nil {
		return e
	}
	if e = applyUpstreamProxy(proxy); e != nil {
		return e
	}
	authCtx, cancelAuth := context.WithTimeout(ctx, 2*time.Minute)
	defer cancelAuth()
	o := oauth.New(id).OnOpenURL(func(u string) { fmt.Fprintln(os.Stderr, "Authorize:", u) })
	if e = o.Build(authCtx); e != nil {
		return fmt.Errorf("OAuth failed")
	}
	cfg, e := config.New(config.WithOAuthClient(o))
	if e != nil {
		return fmt.Errorf("config failed")
	}
	if e = configureSDKProxy(cfg, proxy); e != nil {
		return e
	}
	if cfg.Client != nil {
		defer cfg.Client.CloseIdleConnections()
	}
	client, e := sdkhttp.NewFromCfg(cfg)
	if e != nil {
		return fmt.Errorf("SDK HTTP initialization failed")
	}
	p := newTradeProbe(c)
	p.mu.Lock()
	p.recordLocked("context_create_start", "", time.Now(), 0, 0)
	p.mu.Unlock()
	opts := longbridge.NewOptions(longbridge.WithAuthTimeout(cfg.AuthTimeout), longbridge.WithTimeout(cfg.Timeout), longbridge.WithReadBufferSize(cfg.ReadBufferSize), longbridge.WithReadQueueSize(cfg.ReadQueueSize), longbridge.WithWriteQueueSize(cfg.WriteQueueSize), longbridge.WithMinGzipSize(cfg.MinGzipSize))
	q, e := quote.New(quote.WithQuoteURL(cfg.QuoteUrl), quote.WithHttpClient(client), quote.WithLogLevel(cfg.LogLevel), quote.WithLogger(cfg.Logger()), quote.WithLbOptions(opts), quote.WithEnableOvernight(false), quote.WithLanguage(cfg.Language), quote.WithTransport(quote.TransportWebSocket), quote.OnReconnect(p.reconnect))
	if e != nil {
		return fmt.Errorf("quote context failed")
	}
	defer q.Close()
	p.mu.Lock()
	p.recordLocked("context_create_return", "success", time.Now(), 0, 0)
	p.mu.Unlock()
	q.OnTrade(func(v *quote.PushTrade) { p.observe(v, time.Now()) })
	subCtx, cancelSub := context.WithTimeout(ctx, 10*time.Second)
	p.mu.Lock()
	stopped := p.stopped
	p.mu.Unlock()
	if stopped || ctx.Err() != nil {
		cancelSub()
		p.stop("canceled_before_subscribe")
		e = q.Close()
		p.closeResult(e)
		return p.write(w)
	}
	p.attempt()
	e = q.Subscribe(subCtx, []string{c.symbol}, []quote.SubType{quote.SubTypeTrade}, false)
	returnedAt := time.Now()
	cancelSub()
	if e != nil {
		p.stop("subscribe_failed")
		p.closeResult(q.Close())
		if e = p.write(w); e != nil {
			return e
		}
		return fmt.Errorf("trade subscription failed")
	}
	p.ackAtTime(returnedAt)
	timer := time.NewTimer(c.duration)
	defer timer.Stop()
	var afterHook <-chan time.Time
	var hookTimer *time.Timer
	defer func() {
		if hookTimer != nil {
			hookTimer.Stop()
		}
	}()
wait:
	for {
		select {
		case <-ctx.Done():
			p.stop("canceled")
			break wait
		case <-p.done:
			break wait
		case <-timer.C:
			p.stop("duration")
			break wait
		case <-p.hook:
			p.mu.Lock()
			remaining := 10*time.Second - time.Since(p.hookAt)
			p.mu.Unlock()
			hookTimer = time.NewTimer(max(remaining, 0))
			afterHook = hookTimer.C
		case <-afterHook:
			p.stop("post_hook_window")
			break wait
		}
	}
	// Close the exclusive context before the final report. No raw records
	// or aggregation state are persisted. Close is idempotent in this SDK.
	e = q.Close()
	p.closeResult(e)
	if err := p.write(w); err != nil {
		return err
	}
	if e != nil {
		return fmt.Errorf("quote context close failed")
	}
	return nil
}
