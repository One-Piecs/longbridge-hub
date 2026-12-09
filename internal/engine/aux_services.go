package engine

import (
	"context"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/internal/entitlement"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

// PermissionService retains a detached read-only snapshot after shutdown.
// Only Refresh can contact the provider; it must finish before provider close.
type PermissionService struct {
	service   *entitlement.Service
	admission *admission
}

func newPermissionService(ctx context.Context, s *entitlement.Service) *PermissionService {
	return &PermissionService{service: s, admission: newAdmission(ctx)}
}
func (s *PermissionService) Read() entitlement.Snapshot { return s.service.Read() }
func (s *PermissionService) Refresh(ctx context.Context, now time.Time) (entitlement.Snapshot, error) {
	return admittedCall(s.admission, ctx, func(ctx context.Context) (entitlement.Snapshot, error) { return s.service.Refresh(ctx, now) })
}
func (s *PermissionService) drain() { s.admission.drain() }

// FactorService binds factor operations to the same History lifetime and
// owner-selected identity. The HTTP adapter still validates administrative
// tokens and input receipts; the internal facade is not a public write API.
type FactorService struct{ history *HistoryService }

func NewFactorService(s *HistoryService) (*FactorService, error) {
	if s == nil || s.h.factors == nil || s.h.factorSource == "" || s.source != "longbridge" || s.basis != "date-v1" {
		return nil, hub.ErrInvalid
	}
	return &FactorService{history: s}, nil
}
func (s *FactorService) SelectRecord(ctx context.Context, d storage.Dataset, source, basis string, asOf time.Time) (adjustment.Record, error) {
	if source != s.history.h.factorSource || d.Adjustment != "none" {
		return adjustment.Record{}, hub.ErrInvalid
	}
	return historyCall(s.history, ctx, d, func(ctx context.Context) (adjustment.Record, error) {
		select {
		case s.history.h.factorSlots <- struct{}{}:
			defer func() { <-s.history.h.factorSlots }()
		default:
			return adjustment.Record{}, hub.ErrCapacity
		}
		return s.history.h.factors.SelectRecord(ctx, d, source, basis, asOf)
	})
}
func (s *FactorService) Register(ctx context.Context, f adjustment.FactorSet) (adjustment.Record, error) {
	if !s.history.h.allowFactorWrite {
		return adjustment.Record{}, hub.ErrUnsupported
	}
	symbol, err := hub.Normalize(f.Raw.Symbol)
	if err != nil || symbol != f.Raw.Symbol || f.Source != s.history.h.factorSource || f.Raw.Adjustment != "none" {
		return adjustment.Record{}, hub.ErrInvalid
	}
	return historyCall(s.history, ctx, f.Raw, func(ctx context.Context) (adjustment.Record, error) {
		if _, err := adjustment.ProjectForward(f, f.Raw, f.Interval, nil, time.Now()); err != nil {
			return adjustment.Record{}, err
		}
		if err := ctx.Err(); err != nil {
			return adjustment.Record{}, err
		}
		return s.history.h.factors.Register(ctx, f)
	})
}
