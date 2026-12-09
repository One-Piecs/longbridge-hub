package runtime

import (
	"net"
	"strings"
	"testing"
)

func TestLivePortConflictBeforeProvider(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:44131")
	if err != nil {
		t.Skip("fixed development port is not available for test")
	}
	defer ln.Close()
	t.Setenv("LB_HUB_TOKEN", "test-token-123456789")
	t.Setenv("LB_CLIENT_ID", "never-contact-provider")
	t.Setenv("LB_HUB_DATA", t.TempDir())
	t.Setenv("LB_HUB_PERSIST", "0")
	if err := run(); err == nil || !strings.Contains(err.Error(), "cannot reserve V3 loopback port") {
		t.Fatalf("expected port conflict before OAuth/provider: %v", err)
	}
}
