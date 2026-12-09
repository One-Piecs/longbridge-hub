package engine

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/internal/entitlement"
	"github.com/One-Piecs/longbridge-hub/v3/owner"
)

var ErrAuthRequired = errors.New("auth_required")

// Options are engine policy only. No listener, HTTP token or SDK types.
type Options struct {
	DataDir string
	// ProviderLockDir is the shared per-user OS lock directory, not DataDir.
	// Empty is reserved for synthetic internal sessions (process-only guard).
	ProviderLockDir      string
	QuotePolicy          hub.QuotePolicy
	HistoryEnabled       bool
	HistoryOptions       HistoryOptions
	Source, Scope, Basis string
	Minute               historysync.MinuteRunnerConfig
}

// Connection transfers ownership of one upstream provider to Run.
// Cleanup runs after Provider.Close, including failed startup. BindQuotes
// attaches the owner callback; HistorySource must not create a second owner.
type Connection struct {
	Provider      hub.Provider
	Permissions   *entitlement.Service
	HistorySource func(scope, basis string) (historysync.Source, error)
	BindQuotes    func(func(hub.Quote))
	Cleanup       func()
}
type Factory func(context.Context) (Connection, error)

// Session is borrowed by the adapter for exactly the duration of its callback.
// Raw handles are internal only; the callback must join all calls/streams
// before returning. Quotes share the transport-neutral admission boundary;
// raw Market/History/Entitlement handles are not a public Native API.
type Session struct {
	State          string
	Market         *hub.Hub
	Quotes         *hub.QuoteService
	History        *History
	HistoryService *HistoryService
	Entitlement    *PermissionService
	Factors        *FactorService
	Minute         *historysync.MinuteRunner
}

// Run acquires the data owner, optionally prepares adapter resources before
// contacting the provider, assembles shared services, and drains them when
// use returns. A nil prepare is the no-listener path. The callback is
// synchronous and owns its own admission/draining; no service escapes Run.
// Provider exclusion is independent of DataDir and transport. Production
// adapters use the same per-user OS lock path; synthetic tests may omit it.
// This is not cross-user, cross-host or account-wide exclusion.
func Run(parent context.Context, o Options, prepare func() (func(), error), factory Factory, use func(context.Context, Session) error) (result error) {
	if parent == nil || factory == nil || use == nil || !filepath.IsAbs(o.DataDir) {
		return fmt.Errorf("invalid engine assembly")
	}
	if e := parent.Err(); e != nil {
		return e
	}
	if (!o.HistoryEnabled && len(o.Minute.Targets) > 0) || (o.HistoryEnabled && (o.Source == "" || o.Scope == "" || o.Basis == "" || o.Scope != o.HistoryOptions.Guard.Scope)) {
		return fmt.Errorf("invalid history policy")
	}
	ctx, stop := context.WithCancel(parent)
	defer stop()
	lock, e := owner.Acquire(o.DataDir)
	if e != nil {
		return fmt.Errorf("cannot acquire owner lock: %w", e)
	}
	defer func() { result = errors.Join(result, lock.Release()) }()
	if prepare != nil {
		release, e := prepare()
		if release != nil {
			defer release()
		}
		if e != nil {
			return e
		}
	}
	if e = ctx.Err(); e != nil {
		return e
	}
	providerLock, e := owner.AcquireProvider(o.ProviderLockDir)
	if e != nil {
		return fmt.Errorf("cannot acquire provider owner: %w", e)
	}
	defer func() { result = errors.Join(result, providerLock.Release()) }()
	if e = ctx.Err(); e != nil {
		return e
	}
	conn, e := factory(ctx)
	if conn.Cleanup != nil {
		defer conn.Cleanup()
	}
	// Provider ownership is transferred even if startup reports an error.
	var market *hub.Hub
	if conn.Provider != nil {
		defer func() {
			stop()
			if market != nil {
				result = errors.Join(result, market.Close())
			} else {
				result = errors.Join(result, conn.Provider.Close())
			}
		}()
	}
	if errors.Is(e, ErrAuthRequired) {
		if conn.Provider != nil {
			return fmt.Errorf("invalid auth-required factory result")
		}
		if e = ctx.Err(); e != nil {
			return e
		}
		permissions := newPermissionService(ctx, entitlement.New(entitlement.Unknown("auth_required"), nil))
		defer permissions.drain()
		return use(ctx, Session{State: "auth_required", Entitlement: permissions})
	}
	if e != nil {
		return e
	}
	if e = ctx.Err(); e != nil {
		return e
	}
	if conn.Provider == nil || conn.Permissions == nil || conn.BindQuotes == nil {
		return fmt.Errorf("incomplete provider connection")
	}
	market = hub.New(conn.Provider, 480, 64)
	policy := o.QuotePolicy
	if policy == (hub.QuotePolicy{}) {
		policy = hub.DefaultQuotePolicy()
	}
	quotes, e := hub.NewQuoteServiceContext(ctx, market, policy)
	if e != nil {
		return e
	}
	permissions := newPermissionService(ctx, conn.Permissions)
	session := Session{State: "ok", Market: market, Quotes: quotes, Entitlement: permissions}
	defer func() {
		stop()
		quotes.Drain()
		permissions.drain()
		if session.History != nil {
			result = errors.Join(result, session.History.Close())
		}
	}()
	if o.HistoryEnabled {
		if conn.HistorySource == nil {
			return fmt.Errorf("history source unavailable")
		}
		src, e := conn.HistorySource(o.Scope, o.Basis)
		if e != nil {
			return e
		}
		session.History, e = OpenHistory(ctx, o.DataDir, o.HistoryOptions, src)
		if e != nil {
			return fmt.Errorf("initialize market database: %w", e)
		}
		session.HistoryService, e = NewHistoryService(session.History, o.Source, o.Scope, o.Basis)
		if e != nil {
			return e
		}
		if session.History.Factors() != nil {
			session.Factors, e = NewFactorService(session.HistoryService)
			if e != nil {
				return e
			}
		}
		if len(o.Minute.Targets) > 0 {
			session.Minute, e = historysync.NewMinuteRunnerWithRepair(o.Minute, session.History.Coalescer(), session.History.Store())
			if e != nil {
				return e
			}
		}
	}
	conn.BindQuotes(market.Publish)
	if e = ctx.Err(); e != nil {
		return e
	}
	workers := make(chan struct{})
	go func() { defer close(workers); market.Supervise(ctx, time.Second, 30*time.Second) }()
	defer func() { stop(); <-workers }()
	if session.Minute != nil {
		refreshDone := make(chan struct{})
		go func() { defer close(refreshDone); _ = session.Minute.Run(ctx) }()
		defer func() { stop(); <-refreshDone }()
	}
	return use(ctx, session)
}
