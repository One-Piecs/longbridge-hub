package runtime

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestChildPipeLifetime(t *testing.T) {
	token := strings.Repeat("a", 64)
	for _, extra := range []string{"", "unexpected"} {
		r, w := io.Pipe()
		go func() { _, _ = io.WriteString(w, token+"\n") }()
		ctx, cancel, got, e := childPipe(context.Background(), r)
		if e != nil || got != token || ctx.Err() != nil {
			t.Fatal("handshake failed", e)
		}
		if extra != "" {
			go func() { _, _ = io.WriteString(w, extra); w.Close() }()
		} else {
			w.Close()
		}
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
			t.Fatal("parent close not propagated")
		}
		cancel()
		r.Close()
	}
	for _, bad := range []string{"", "short\n", strings.Repeat("Z", 64) + "\n", strings.Repeat("a", 64) + "x"} {
		if _, cancel, _, e := childPipe(context.Background(), strings.NewReader(bad)); e == nil {
			cancel()
			t.Fatal("invalid handshake accepted")
		}
	}
}
func TestChildInstallationBoundary(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("LOCALAPPDATA", filepath.Join(home, "local"))
	cfg, data, app, e := childInstallation()
	if e != nil {
		t.Fatal(e)
	}
	for _, p := range []string{filepath.Dir(cfg), data, app} {
		if e = os.MkdirAll(p, 0700); e != nil {
			t.Fatal(e)
		}
	}
	base := "LB_CLIENT_ID=\nLB_HUB_TOKEN=fixture-local-service-token\nLB_HUB_DATA=" + data + "\nLB_HUB_PERSIST=0\n"
	if e = os.WriteFile(cfg, []byte(base), 0600); e != nil {
		t.Fatal(e)
	}
	if _, e = childValues(cfg); e != nil {
		t.Fatal(e)
	}
	if _, e = childValues(filepath.Join(home, "other.env")); e == nil {
		t.Fatal("arbitrary config admitted")
	}
	pending := filepath.Join(app, "upgrade.pending")
	if e = os.WriteFile(pending, []byte("fixture"), 0600); e != nil {
		t.Fatal(e)
	}
	if _, e = childValues(cfg); e == nil {
		t.Fatal("pending upgrade admitted")
	}
	if e = os.Remove(pending); e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(cfg, []byte(strings.Replace(base, data, filepath.Join(home, "wrong"), 1)), 0600); e != nil {
		t.Fatal(e)
	}
	if _, e = childValues(cfg); e == nil {
		t.Fatal("data override admitted")
	}
	if runtime.GOOS != "windows" {
		if e = os.WriteFile(cfg, []byte(base), 0600); e != nil {
			t.Fatal(e)
		}
		if e = os.Chmod(cfg, 0644); e != nil {
			t.Fatal(e)
		}
		if _, e = childValues(cfg); e == nil {
			t.Fatal("public config admitted")
		}
	}
}

func TestChildActualHelper(t *testing.T) {
	if os.Getenv("V3_CHILD_FIXTURE") != "1" {
		return
	}
	if e := runChild(context.Background(), os.Getenv("V3_CHILD_CONFIG"), os.Stdin); e != nil {
		os.Exit(3)
	}
	os.Exit(0)
}

func TestChildActualLifecycle(t *testing.T) {
	ln, e := net.Listen("tcp4", "127.0.0.1:44131")
	if e != nil {
		t.Fatal("development test requires free loopback port", e)
	}
	ln.Close()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("LOCALAPPDATA", filepath.Join(home, "local"))
	t.Setenv("APPDATA", filepath.Join(home, "roaming"))
	cfg, data, app, e := childInstallation()
	if e != nil {
		t.Fatal(e)
	}
	for _, p := range []string{filepath.Dir(cfg), data, app} {
		if e = os.MkdirAll(p, 0700); e != nil {
			t.Fatal(e)
		}
	}
	original := []byte("LB_CLIENT_ID=\nLB_HUB_TOKEN=fixture-installed-token\nLB_HUB_DATA=" + data + "\nLB_HUB_PERSIST=0\n")
	if e = os.WriteFile(cfg, original, 0600); e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	start := func(token string) (*exec.Cmd, io.WriteCloser, <-chan error) {
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestChildActualHelper$")
		cmd.Env = append(os.Environ(), "V3_CHILD_FIXTURE=1", "V3_CHILD_CONFIG="+cfg)
		pipe, e := cmd.StdinPipe()
		if e != nil {
			t.Fatal(e)
		}
		if e = cmd.Start(); e != nil {
			t.Fatal(e)
		}
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		if _, e = io.WriteString(pipe, token+"\n"); e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { pipe.Close(); _ = cmd.Process.Kill() })
		return cmd, pipe, done
	}
	token := strings.Repeat("a", 64)
	_, pipe, done := start(token)
	tr := &http.Transport{Proxy: nil}
	defer tr.CloseIdleConnections()
	c := &http.Client{Transport: tr, Timeout: time.Second}
	status := func(token string) int {
		req, _ := http.NewRequestWithContext(ctx, "GET", "http://127.0.0.1:44131/v3/status", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		resp, e := c.Do(req)
		if e != nil {
			return 0
		}
		defer resp.Body.Close()
		if resp.StatusCode == 200 {
			raw, _ := io.ReadAll(resp.Body)
			if !bytes.Contains(raw, []byte("auth_required")) {
				t.Error("unexpected provider state")
			}
		}
		return resp.StatusCode
	}
	until := time.Now().Add(8 * time.Second)
	for status(token) != 200 {
		select {
		case e := <-done:
			t.Fatal("child exited before readiness", e)
		default:
		}
		if time.Now().After(until) {
			t.Fatal("child not ready")
		}
		time.Sleep(100 * time.Millisecond)
	}
	if status("fixture-installed-token") != 401 {
		t.Fatal("installed token admitted")
	}
	_, second, secondDone := start(strings.Repeat("b", 64))
	select {
	case e := <-secondDone:
		if e == nil {
			t.Fatal("competing child admitted")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("competing child failed to exit")
	}
	second.Close()
	if status(token) != 200 {
		t.Fatal("first child displaced")
	}
	pipe.Close()
	select {
	case e := <-done:
		if e != nil {
			t.Fatal("graceful parent EOF failed", e)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("child retained owner after EOF")
	}
	tr.CloseIdleConnections()
	if e = managedQuiescent(cfg); e != nil {
		t.Fatal("owner/port not released", e)
	}
	raw, e := os.ReadFile(cfg)
	if e != nil || !bytes.Equal(raw, original) {
		t.Fatal("config mutated")
	}
	if _, e = os.Stat(filepath.Join(data, "market.db")); !os.IsNotExist(e) {
		t.Fatal("unauthorized child created market DB")
	}
}
