package runtime_test

import (
	"context"
	hubruntime "github.com/One-Piecs/longbridge-hub/v3/live/runtime"
	"testing"
)

// Compile and exercise the same public API available to another module.
func TestImportableRuntimeOffline(t *testing.T) {
	r, e := hubruntime.New(hubruntime.Config{Values: map[string]string{
		"LB_HUB_DATA": t.TempDir(), "LB_HUB_TOKEN": "external-fixture-token",
	}})
	if e != nil {
		t.Fatal(e)
	}
	if r.Status().State != "new" {
		t.Fatal(r.Status())
	}
	if e = r.Close(context.Background()); e != nil {
		t.Fatal(e)
	}
	select {
	case <-r.Done():
	default:
		t.Fatal("unstarted close not completed")
	}
	if e = r.Start(context.Background()); e == nil {
		t.Fatal("closed runtime reused")
	}
}
