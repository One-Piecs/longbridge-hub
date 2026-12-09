package native

import (
	"errors"

	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"github.com/One-Piecs/longbridge-hub/v3/calendar"
	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/internal/engine"
	"github.com/One-Piecs/longbridge-hub/v3/internal/entitlement"
	"github.com/One-Piecs/longbridge-hub/v3/internal/marketcontract"
	lbprovider "github.com/One-Piecs/longbridge-hub/v3/internal/provider/longbridge"
	"github.com/One-Piecs/longbridge-hub/v3/owner"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

var (
	ErrCalendarVersionUnavailable   = calendar.ErrOutOfCoverage
	ErrCalendarUnavailable          = marketcontract.ErrCalendarUnavailable
	ErrAuditTruncated               = historysync.ErrAuditTruncated
	ErrFactorRead                   = marketcontract.ErrFactorRead
	ErrPlanUnavailable              = marketcontract.ErrPlanUnavailable
	ErrHistoryRateLimited           = historysync.ErrRateLimited
	ErrHistorySymbolBudget          = historysync.ErrSymbolBudget
	ErrHistoryBusy                  = historysync.ErrBusy
	ErrHistoryPageBudget            = historysync.ErrPageBudget
	ErrCompatTruncated              = marketcontract.ErrCompatTruncated
	ErrCompatUnrepresentable        = marketcontract.ErrCompatUnrepresentable
	ErrCompatRead                   = marketcontract.ErrCompatRead
	ErrCursor                       = storage.ErrCursor
	ErrCursorExpired                = storage.ErrCursorExpired
	ErrFactorUnavailable            = adjustment.ErrFactorUnavailable
	ErrInvalid                      = hub.ErrInvalid
	ErrClosed                       = hub.ErrClosed
	ErrCapacity                     = hub.ErrCapacity
	ErrUnsupported                  = hub.ErrUnsupported
	ErrOwnerHeld                    = owner.ErrHeld
	ErrMemberMismatch                = lbprovider.ErrMemberMismatch
	ErrAuthRequired                 = engine.ErrAuthRequired
	ErrNotReady                     = errors.New("native engine not ready")
	ErrAlreadyUsed                  = errors.New("native engine already used")
	ErrAuthorizedUnavailable        = lbprovider.ErrIsolatedSDKUnavailable
	ErrPermissionRefreshUnavailable = entitlement.ErrUnavailable
	ErrPermissionRefreshRateLimited = entitlement.ErrRateLimited
	ErrPermissionRefreshFailed      = entitlement.ErrRefreshFailed
)
