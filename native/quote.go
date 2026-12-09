package native

import (
	"context"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/internal/entitlement"
)

type Quote = hub.Quote
type Event = hub.Event
type PermissionSnapshot = entitlement.Snapshot
type PermissionPackage = entitlement.Package
type PermissionMarket = entitlement.Market
type PermissionRate = entitlement.Rate

// PullQuotes shares the same admission and local budget as standalone Hub.
func (e *Engine) PullQuotes(ctx context.Context, symbols []string) ([]Quote, error) {
	s, finish, err := e.borrow(ctx, false)
	if err != nil {
		return nil, err
	}
	defer finish()
	return s.Quotes.Pull(ctx, symbols)
}

// Subscribe is a synchronous bounded stream. consume must observe the
// supplied context, return on cancellation, and must not retain the channel
// or call Close/Wait on this Engine from within the callback.
func (e *Engine) Subscribe(ctx context.Context, symbols []string, consume func(context.Context, <-chan Event) error) error {
	s, finish, err := e.borrow(ctx, false)
	if err != nil {
		return err
	}
	defer finish()
	return s.Quotes.Stream(ctx, symbols, consume)
}

// Permissions reads a detached provider-reported snapshot without I/O.
func (e *Engine) Permissions(ctx context.Context) (PermissionSnapshot, error) {
	s, finish, err := e.borrow(ctx, true)
	if err != nil {
		return PermissionSnapshot{}, err
	}
	defer finish()
	return s.Entitlement.Read(), nil
}

// RefreshPermissions is explicitly requested and shares the provider budget.
func (e *Engine) RefreshPermissions(ctx context.Context) (PermissionSnapshot, error) {
	s, finish, err := e.borrow(ctx, false)
	if err != nil {
		return PermissionSnapshot{}, err
	}
	defer finish()
	return s.Entitlement.Refresh(ctx, time.Now())
}

type PermissionProbe = hub.PermissionProbe

// ProbePermission performs one explicitly requested quote probe under the
// ordinary shared pull budget. Observed quote access is not realtime proof.
func (e *Engine) ProbePermission(ctx context.Context, symbol string) (PermissionProbe, error) {
	s, finish, err := e.borrow(ctx, false)
	if err != nil {
		return PermissionProbe{}, err
	}
	defer finish()
	return s.Quotes.Probe(ctx, symbol)
}

// QuoteBudget returns a detached snapshot of local admission counters,
// not provider entitlements. Keys match the existing HTTP budget contract.
func (e *Engine) QuoteBudget(ctx context.Context) (map[string]any, error) {
	s, finish, err := e.borrow(ctx, false)
	if err != nil {
		return nil, err
	}
	defer finish()
	return s.Quotes.Budget(), nil
}
