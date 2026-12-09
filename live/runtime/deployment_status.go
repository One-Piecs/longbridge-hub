package runtime

import (
	"fmt"
	"github.com/One-Piecs/longbridge-hub/v3/internal/diagnostics"
	"io"
	"net"
	"net/http"
	"regexp"

	"github.com/One-Piecs/longbridge-hub/v3/owner"
)

var statusToken = regexp.MustCompile(`^[A-Za-z0-9._~+/-]{16,256}$`)

// No redirects, proxy, provider calls or server body disclosure.
func managedStatus(path string, out io.Writer) int {
	values, err := loadManagedConfig(path)
	if err != nil || !statusToken.MatchString(values["LB_HUB_TOKEN"]) {
		return 1
	}
	client := diagnostics.LocalClient()
	defer client.CloseIdleConnections()
	return deploymentStatus(client, "http://127.0.0.1:44131", values["LB_HUB_TOKEN"], out)
}

func deploymentStatus(client *http.Client, base, token string, out io.Writer) int {
	return diagnostics.DeploymentStatus(client, base, token, out)
}

// Verify a stopped local owner and free loopback port. The check releases
// both resources on return; it is not an account-wide exclusion guarantee.
func managedQuiescent(path string) error {
	v, e := loadManagedConfig(path)
	if e != nil {
		return e
	}
	lock, e := owner.Acquire(v["LB_HUB_DATA"])
	if e != nil {
		return fmt.Errorf("data owner not quiescent")
	}
	defer lock.Release()
	ln, e := net.Listen("tcp4", "127.0.0.1:44131")
	if e != nil {
		return fmt.Errorf("loopback port not quiescent")
	}
	return ln.Close()
}
