// Package engine owns market resources, independent of transport and SDK.
package engine

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/persist"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

type HistoryOptions struct {
	Guard            historysync.GuardConfig
	FactorSource     string
	AllowFactorWrite bool
}

// History owns all persistent resources. Borrowed handles are only usable
// while the caller retains the owner lock and has not begun shutdown.
type History struct {
	store            *storage.Store
	flights          *historysync.Coalescer
	factors          *adjustment.Registry
	guard            historysync.GuardConfig
	admission        *admission
	factorSource     string
	factorSlots      chan struct{}
	revisionSlots    chan struct{}
	allowFactorWrite bool
	once             sync.Once
	closeErr         error
}

func (h *History) Store() *storage.Store             { return h.store }
func (h *History) Coalescer() *historysync.Coalescer { return h.flights }
func (h *History) Factors() *adjustment.Registry     { return h.factors }
func (h *History) Budget(ctx context.Context) (storage.BudgetView, error) {
	return admittedCall(h.admission, ctx, func(ctx context.Context) (storage.BudgetView, error) {
		return h.store.HistoryBudgetView(ctx, storage.HistoryBudget(h.guard), time.Now())
	})
}

// OpenHistory requires an existing exclusive data owner. It does not
// acquire ownership, authorize retention or start any provider request.
// Callers must validate policy and obtain retention authorization first.
func OpenHistory(ctx context.Context, dir string, c HistoryOptions, src historysync.Source) (out *History, err error) {
	if ctx == nil {
		return nil, hub.ErrInvalid
	}
	if e := ctx.Err(); e != nil {
		return nil, e
	}
	if !filepath.IsAbs(dir) || src == nil || (c.AllowFactorWrite && c.FactorSource == "") {
		return nil, fmt.Errorf("invalid history assembly")
	}
	h := &History{guard: c.Guard, admission: newAdmission(ctx), factorSource: c.FactorSource, factorSlots: make(chan struct{}, 4), revisionSlots: make(chan struct{}, 8), allowFactorWrite: c.AllowFactorWrite}
	defer func() {
		if err != nil {
			err = errors.Join(err, h.Close())
		}
	}()
	h.store, err = persist.Open(filepath.Join(dir, "market.db"))
	if err != nil {
		return nil, err
	}
	guard, err := historysync.NewPersistentGuardedSource(src, c.Guard, h.store)
	if err != nil {
		return nil, err
	}
	e, err := historysync.New(h.store, guard, historysync.Config{PageSize: 1000, MaxPages: 32, MaxPending: 16})
	if err != nil {
		return nil, err
	}
	h.flights, err = historysync.NewCoalescer(e, 30*time.Second)
	if err != nil {
		return nil, err
	}
	if c.FactorSource != "" {
		factorCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		path := filepath.Join(dir, "factors.db")
		h.factors, err = persist.OpenExistingFactorRegistryReadOnly(factorCtx, path)
		if err != nil {
			return nil, err
		}
		if c.AllowFactorWrite {
			err = h.factors.Close()
			h.factors = nil
			if err != nil {
				return nil, err
			}
			h.factors, err = persist.OpenFactorRegistry(factorCtx, path, 1024)
			if err != nil {
				return nil, err
			}
		}
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	return h, nil
}

// Call only after transport admissions and background refresh have stopped.
// Coalescer.Close cancels and joins in-flight history jobs before closing
// either database. A blocked source keeps Close blocked and ownership held.
func (h *History) Close() error {
	if h == nil {
		return nil
	}
	h.once.Do(func() {
		if h.admission != nil {
			h.admission.drain()
		}
		if h.flights != nil {
			h.flights.Close()
		}
		if h.factors != nil {
			h.closeErr = errors.Join(h.closeErr, h.factors.Close())
		}
		if h.store != nil {
			h.closeErr = errors.Join(h.closeErr, h.store.Close())
		}
	})
	return h.closeErr
}
