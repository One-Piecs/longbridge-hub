package runtime

import (
	"github.com/One-Piecs/longbridge-hub/v3/internal/entitlement"
	lbprovider "github.com/One-Piecs/longbridge-hub/v3/internal/provider/longbridge"
	"github.com/One-Piecs/longbridge-hub/v3/internal/transport/httpapi"
	"github.com/longbridge/openapi-go/quote"
	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
	"net/http"
	"time"
)

// Compatibility names retained within runtime while the assembly is split.
type permissionHealth = entitlement.Snapshot
type permissionPackage = entitlement.Package
type permissionMarket = entitlement.Market
type permissionRate = entitlement.Rate
type permissionService = entitlement.Service
type rawProfileSDK = lbprovider.RawProfileSDK

func unknownPermissions(state string) permissionHealth { return entitlement.Unknown(state) }
func startupPermissions(p *quote.UserProfile, now time.Time) permissionHealth {
	return lbprovider.StartupPermissions(p, now)
}
func captureStartupPermissions(transport string, p func() *quote.UserProfile, now time.Time) permissionHealth {
	return lbprovider.CaptureStartupPermissions(transport, p, now)
}
func rawPermissions(p *quotev1.UserQuoteProfileResponse, now time.Time) permissionHealth {
	return lbprovider.RawPermissions(p, now)
}
func newPermissionService(transport string, q *quote.QuoteContext, now time.Time) *permissionService {
	return lbprovider.NewPermissionService(transport, q, now)
}
func withPermissionHealth(next http.Handler, token, status string, p permissionHealth) http.Handler {
	return httpapi.WithPermissionHealth(next, token, status, p)
}
func withPermissionService(next http.Handler, token, status string, s httpapi.PermissionService) http.Handler {
	return httpapi.WithPermissionService(next, token, status, s)
}
