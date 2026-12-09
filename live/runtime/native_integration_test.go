package runtime_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
	"time"

	hubruntime "github.com/One-Piecs/longbridge-hub/v3/live/runtime"
	"github.com/One-Piecs/longbridge-hub/v3/native"
)

func nativeFixtureHome(t *testing.T) string {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("LB_HUB_TOKEN", "")
	t.Setenv("LB_CLIENT_ID", "ignored-host-client")
	t.Setenv("HTTP_PROXY", "http://host-proxy.invalid:8080")
	t.Setenv("HTTPS_PROXY", "http://host-proxy.invalid:8080")
	t.Setenv("NO_PROXY", "host.invalid")
	t.Setenv("LONGBRIDGE_ENV", "staging")
	return home
}

func TestNativeOccupiedHTTPPort(t *testing.T) {
	home := nativeFixtureHome(t)
	ln, err := net.Listen("tcp4", "127.0.0.1:44131")
	if err != nil {
		t.Fatal("fixture must reserve legacy port", err)
	}
	defer ln.Close()
	before := os.Environ()
	sort.Strings(before)
	client, transport := http.DefaultClient, http.DefaultTransport
	logger, flags, prefix := log.Writer(), log.Flags(), log.Prefix()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	e, err := native.New(native.Config{DataDir: filepath.Join(home, "native")})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close(context.Background())
	if err = e.Start(ctx); err != nil {
		t.Fatal("native incorrectly needs the fixed port", err)
	}
	if e.Status().State != native.StateAuthRequired {
		t.Fatal(e.Status())
	}
	p, err := e.Permissions(ctx)
	if err != nil || p.ProviderRequestPerformed || p.State != "auth_required" {
		t.Fatal(p, err)
	}
	// Native must not release or take over a listener owned by its host.
	if err = e.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if another, err := net.Listen("tcp4", "127.0.0.1:44131"); err == nil {
		another.Close()
		t.Fatal("host listener released")
	}
	after := os.Environ()
	sort.Strings(after)
	if !reflect.DeepEqual(before, after) || http.DefaultClient != client || http.DefaultTransport != transport || log.Writer() != logger || log.Flags() != flags || log.Prefix() != prefix {
		t.Fatal("host globals changed")
	}
	// With no host listener, the same public API must leave the port free
	// throughout startup and execution, not merely release it on shutdown.
	if err = ln.Close(); err != nil {
		t.Fatal(err)
	}
	next, err := native.New(native.Config{DataDir: filepath.Join(home, "native")})
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close(context.Background())
	if err = next.Start(ctx); err != nil {
		t.Fatal(err)
	}
	probe, err := net.Listen("tcp4", "127.0.0.1:44131")
	if err != nil {
		t.Fatal("native bound legacy port", err)
	}
	defer probe.Close()
	if err = next.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

// The child exists solely in the integration harness. It starts the real
// legacy HTTP Runtime in a different OS process, not an imitation of owner
// locking. The production Native Engine never creates this process.
func TestNativeHTTPChildFixture(t *testing.T) {
	mode := os.Getenv("HUB_NATIVE_HTTP_FIXTURE")
	if mode == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	r, err := hubruntime.New(hubruntime.Config{Values: map[string]string{"LB_HUB_DATA": os.Getenv("HUB_NATIVE_HTTP_DATA"), "LB_HUB_TOKEN": "native-http-fixture-token"}})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	err = r.Start(ctx)
	if mode == "refuse" {
		if !errors.Is(err, native.ErrOwnerHeld) {
			t.Fatal("HTTP process bypassed native owner", err)
		}
		return
	}
	if mode != "hold" {
		t.Fatal("unknown fixture mode")
	}
	if err != nil || r.Status().State != "auth_required" {
		t.Fatal("HTTP child startup", err, r.Status())
	}
	ready := os.Getenv("HUB_NATIVE_HTTP_READY")
	if err = os.WriteFile(ready, []byte("ready"), 0600); err != nil {
		t.Fatal(err)
	}
	// Parent closing the test-control pipe releases this runtime. The context
	// also bounds the engine lifetime if the parent disappears unexpectedly.
	_, _ = io.Copy(io.Discard, os.Stdin)
	if err = r.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestNativeHTTPProcessExclusion(t *testing.T) {
	home := nativeFixtureHome(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ready := filepath.Join(home, "http-ready")
	command := func(mode string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, exe, "-test.run=^TestNativeHTTPChildFixture$", "-test.count=1")
		cmd.Env = append(os.Environ(), "HUB_NATIVE_HTTP_FIXTURE="+mode, "HUB_NATIVE_HTTP_DATA="+filepath.Join(home, "http"), "HUB_NATIVE_HTTP_READY="+ready)
		return cmd
	}
	child := command("hold")
	in, err := child.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	child.Stdout = os.Stdout
	child.Stderr = os.Stderr
	if err = child.Start(); err != nil {
		in.Close()
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- child.Wait() }()
	// Ensure failures cannot leave a helper holding the port or lock.
	defer func() { _ = in.Close(); _ = child.Process.Kill() }()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		if _, err = os.Stat(ready); err == nil {
			break
		}
		select {
		case err = <-exited:
			t.Fatal("HTTP child exited before ready", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-ticker.C:
		}
	}
	n, err := native.New(native.Config{DataDir: filepath.Join(home, "native")})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close(context.Background())
	if err = n.Start(ctx); !errors.Is(err, native.ErrOwnerHeld) {
		t.Fatal("native bypassed HTTP owner", err)
	}
	// HTTP child may shut down normally, then Native may acquire the owner
	// even though it uses a different data directory.
	if err = in.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err = <-exited:
		if err != nil {
			t.Fatal("HTTP child shutdown", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	live, err := native.New(native.Config{DataDir: filepath.Join(home, "native")})
	if err != nil {
		t.Fatal(err)
	}
	defer live.Close(context.Background())
	if err = live.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if out, err := command("refuse").CombinedOutput(); err != nil {
		t.Fatal(fmt.Sprintf("reverse exclusion failed: %v: %s", err, out))
	}
	// Failed HTTP startup had reserved its port before checking provider owner;
	// it must release that reservation without changing Native ownership.
	probe, err := net.Listen("tcp4", "127.0.0.1:44131")
	if err != nil {
		t.Fatal("failed HTTP startup leaked port", err)
	}
	if err = probe.Close(); err != nil {
		t.Fatal(err)
	}
	if live.Status().State != native.StateAuthRequired {
		t.Fatal(live.Status())
	}
	if err = live.Close(ctx); err != nil {
		t.Fatal(err)
	}
	r, err := hubruntime.New(hubruntime.Config{Values: map[string]string{"LB_HUB_DATA": filepath.Join(home, "http"), "LB_HUB_TOKEN": "native-http-fixture-token"}})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	if err = r.Start(ctx); err != nil {
		t.Fatal("HTTP did not recover after Native close", err)
	}
	if err = r.Close(ctx); err != nil {
		t.Fatal(err)
	}
}
