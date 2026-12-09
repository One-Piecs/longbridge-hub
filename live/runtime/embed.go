package runtime

import (
	"context"
	"fmt"
	hubconfig "github.com/One-Piecs/longbridge-hub/v3/internal/config"
	"github.com/One-Piecs/longbridge-hub/v3/internal/engine"
	"strings"
	"sync"

	"github.com/longbridge/openapi-go/quote"
)

// ErrAuthRequired tells the runtime to expose only the authenticated
// auth_required status handler. It never starts interactive authorization.
var ErrAuthRequired = engine.ErrAuthRequired

type QuoteOptions struct {
	ClientID string
	ProxyURL string
}

// QuoteFactory initializes one owned SDK context AFTER data and port
// exclusion. It must honor ctx, must not mutate process globals, must not
// interactively authorize, and must return ErrAuthRequired for absent auth.
// The runtime owns the returned context and calls Close before cleanup.
// A nil factory is supported only for an empty client ID (offline auth_required).
// The SDK-specific isolated factory is a separate integration requirement.
type QuoteFactory func(context.Context, QuoteOptions) (q *quote.QuoteContext, transport string, cleanup func(), err error)

type Config struct {
	// Values use the same strict allowlist and validation as managed hub.env.
	// New copies them; no configuration is inherited from os.Getenv.
	Values       map[string]string
	QuoteFactory QuoteFactory
}

// LoadConfig reads an existing managed file without modifying the process
// environment or starting an upstream connection.
func LoadConfig(path string) (Config, error) {
	v, e := loadManagedConfig(path)
	if e != nil {
		return Config{}, e
	}
	return Config{Values: v}, nil
}

type Status struct {
	State   string
	Address string
}

type Runtime struct {
	values  map[string]string
	factory QuoteFactory
	mu      sync.Mutex
	started bool
	state   string
	cancel  context.CancelFunc
	ready   chan struct{}
	done    chan struct{}
	err     error
}

// New is offline. Embedded mode is loopback only; network ownership and
// credentials are explicit, and no CLI-only proxy initialization is used.
func New(cfg Config) (*Runtime, error) {
	allowed := map[string]bool{}
	for _, k := range hubconfig.Keys() {
		allowed[k] = true
	}
	v := make(map[string]string, len(cfg.Values))
	for k, val := range cfg.Values {
		if !allowed[k] || len(val) > 4096 || strings.ContainsAny(val, "\x00\r\n") || strings.TrimSpace(val) != val {
			return nil, fmt.Errorf("invalid embedded config value")
		}
		v[k] = val
	}
	for _, k := range []string{"LB_HUB_LAN_LISTEN", "LB_HUB_LAN_CIDR", "LB_HUB_LAN_TOKEN", "LB_HUB_LAN_CERT", "LB_HUB_LAN_KEY"} {
		if v[k] != "" {
			return nil, fmt.Errorf("embedded runtime is loopback only")
		}
	}
	if !statusToken.MatchString(v["LB_HUB_TOKEN"]) {
		return nil, fmt.Errorf("invalid embedded token")
	}
	if _, e := validateManagedValues(v); e != nil {
		return nil, e
	}
	factory := cfg.QuoteFactory
	if factory == nil {
		if v["LB_CLIENT_ID"] != "" || v["LB_HUB_UPSTREAM_PROXY"] != "" || v["LB_HUB_SOCKS5_PROXY"] != "" {
			return nil, fmt.Errorf("isolated SDK factory required")
		}
		factory = func(context.Context, QuoteOptions) (*quote.QuoteContext, string, func(), error) {
			return nil, "", nil, ErrAuthRequired
		}
	}
	return &Runtime{values: v, factory: factory, state: "new", ready: make(chan struct{}), done: make(chan struct{})}, nil
}

// Start launches one runtime and waits until the listener is reserved and
// handlers are assembled, or startup fails. ctx governs the entire lifetime,
// not just readiness. A Runtime is single-use; create a new one to restart.
func (r *Runtime) Start(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("context required")
	}
	r.mu.Lock()
	if r.started || r.state != "new" {
		r.mu.Unlock()
		return fmt.Errorf("runtime already used")
	}
	r.started = true
	r.state = "starting"
	life, cancel := context.WithCancel(ctx)
	r.cancel = cancel
	r.mu.Unlock()
	go func() {
		e := runRuntime(life, func(k string) string { return r.values[k] }, r.factory, func(state string) {
			r.mu.Lock()
			if r.state != "closing" {
				r.state = state
				close(r.ready)
			}
			r.mu.Unlock()
		})
		cancel()
		r.mu.Lock()
		r.err = e
		r.state = "closed"
		close(r.done)
		r.mu.Unlock()
	}()
	select {
	case <-r.ready:
		if ctx.Err() != nil {
			return ctx.Err()
		}
		select {
		case <-r.done:
			if e := r.result(); e != nil {
				return e
			}
			return fmt.Errorf("runtime closed during startup")
		default:
			return nil
		}
	case <-r.done:
		e := r.result()
		if e == nil {
			return fmt.Errorf("runtime closed before ready")
		}
		return e
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *Runtime) result() error          { r.mu.Lock(); defer r.mu.Unlock(); return r.err }
func (r *Runtime) Ready() <-chan struct{} { return r.ready }
func (r *Runtime) Done() <-chan struct{}  { return r.done }
func (r *Runtime) Status() Status {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := Status{State: r.state}
	if r.state == "ok" || r.state == "auth_required" {
		s.Address = "http://127.0.0.1:44131"
	}
	return s
}

// Close requests cancellation and waits for actual resource release. If
// the deadline expires, the caller must not start another owner or assume
// the database is closed. The library never terminates the host process.
func (r *Runtime) Close(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("context required")
	}
	r.mu.Lock()
	if !r.started {
		if r.state == "new" {
			r.state = "closed"
			close(r.done)
		}
		r.mu.Unlock()
		return nil
	}
	if r.state != "closed" {
		r.state = "closing"
	}
	r.cancel()
	r.mu.Unlock()
	select {
	case <-r.done:
		return r.result()
	case <-ctx.Done():
		return ctx.Err()
	}
}
