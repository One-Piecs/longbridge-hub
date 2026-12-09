package native

import (
 "errors"

 "github.com/One-Piecs/longbridge-hub/v3/adjustment"
 "github.com/One-Piecs/longbridge-hub/v3/storage"
 "github.com/One-Piecs/longbridge-hub/v3/hub"
 "github.com/One-Piecs/longbridge-hub/v3/internal/engine"
 "github.com/One-Piecs/longbridge-hub/v3/internal/entitlement"
 lbprovider "github.com/One-Piecs/longbridge-hub/v3/internal/provider/longbridge"
 "github.com/One-Piecs/longbridge-hub/v3/owner"
)

var (
 ErrCursor=storage.ErrCursor
 ErrCursorExpired=storage.ErrCursorExpired
 ErrFactorUnavailable=adjustment.ErrFactorUnavailable
 ErrInvalid=hub.ErrInvalid
 ErrClosed=hub.ErrClosed
 ErrCapacity=hub.ErrCapacity
 ErrUnsupported=hub.ErrUnsupported
 ErrOwnerHeld=owner.ErrHeld
 ErrAuthRequired=engine.ErrAuthRequired
 ErrNotReady=errors.New("native engine not ready")
 ErrAlreadyUsed=errors.New("native engine already used")
 ErrAuthorizedUnavailable=lbprovider.ErrIsolatedSDKUnavailable
 ErrPermissionRefreshUnavailable=entitlement.ErrUnavailable
 ErrPermissionRefreshRateLimited=entitlement.ErrRateLimited
 ErrPermissionRefreshFailed=entitlement.ErrRefreshFailed
)
