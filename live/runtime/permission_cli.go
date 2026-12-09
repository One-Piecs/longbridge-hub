package runtime

import (
	"github.com/One-Piecs/longbridge-hub/v3/internal/diagnostics"
	"io"
	"net/http"
)

// Explicit local diagnostic; uses config token without putting it on argv.
// Exit 2 means no usable profile, not denied market entitlement.
func managedPermissions(path string, out io.Writer) int {
	v, e := loadManagedConfig(path)
	if e != nil || !statusToken.MatchString(v["LB_HUB_TOKEN"]) {
		return 1
	}
	c := diagnostics.LocalClient()
	defer c.CloseIdleConnections()
	return readLocalPermissions(c, "http://127.0.0.1:44131", v["LB_HUB_TOKEN"], out)
}
func readLocalPermissions(c *http.Client, base, token string, out io.Writer) int {
	return diagnostics.ReadLocalPermissions(c, base, token, out)
}
