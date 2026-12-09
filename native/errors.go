package native

import (
 "errors"

 "github.com/One-Piecs/longbridge-hub/v3/hub"
 "github.com/One-Piecs/longbridge-hub/v3/internal/engine"
 "github.com/One-Piecs/longbridge-hub/v3/internal/entitlement"
 "github.com/One-Piecs/longbridge-hub/v3/owner"
)

var (
 ErrInvalid=hub.ErrInvalid
 ErrClosed=hub.ErrClosed
 ErrCapacity=hub.ErrCapacity
 ErrUnsupported=hub.ErrUnsupported
 ErrOwnerHeld=owner.ErrHeld
 ErrAuthRequired=engine.ErrAuthRequired
 ErrNotReady=errors.New("native engine not ready")
 ErrAlreadyUsed=errors.New("native engine already used")
 ErrAuthorizedUnavailable=errors.New("authorized native startup not yet enabled")
 ErrPermissionRefreshUnavailable=entitlement.ErrUnavailable
 ErrPermissionRefreshRateLimited=entitlement.ErrRateLimited
 ErrPermissionRefreshFailed=entitlement.ErrRefreshFailed
)
