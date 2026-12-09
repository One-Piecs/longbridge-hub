package runtime

import (
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"time"
)

// Use the existing installed owner directory, not another OAuth identity
// or arbitrary database. No implicit installation or adoption.
func childInstallation() (configPath, dataPath, appPath string, err error) {
	home, e := os.UserHomeDir()
	if e != nil || !filepath.IsAbs(home) {
		return "", "", "", fmt.Errorf("private home unavailable")
	}
	switch runtime.GOOS {
	case "linux":
		appPath = filepath.Join(home, ".local", "lib", "longbridge-hub-v3")
		configPath = filepath.Join(home, ".config", "longbridge-hub-v3", "hub.env")
		dataPath = filepath.Join(home, ".longbridge-hub-v3")
	case "darwin":
		appPath = filepath.Join(home, "Library", "Application Support", "longbridge-hub-v3")
		configPath = filepath.Join(appPath, "hub.env")
		dataPath = filepath.Join(home, ".longbridge-hub-v3")
	case "windows":
		base := os.Getenv("LOCALAPPDATA")
		if !filepath.IsAbs(base) {
			return "", "", "", fmt.Errorf("local app data unavailable")
		}
		appPath = filepath.Join(base, "longbridge-hub-v3")
		configPath = filepath.Join(appPath, "hub.env")
		dataPath = filepath.Join(appPath, "data")
	default:
		return "", "", "", fmt.Errorf("unsupported child platform")
	}
	return
}
func childValues(path string) (map[string]string, error) {
	want, data, app, e := childInstallation()
	if e != nil {
		return nil, e
	}
	if path != want {
		return nil, fmt.Errorf("child requires standard managed configuration")
	}
	for _, p := range []string{app, filepath.Dir(want), data} {
		st, e := os.Lstat(p)
		if e != nil || !st.IsDir() || st.Mode()&os.ModeSymlink != 0 || (runtime.GOOS != "windows" && st.Mode().Perm()&0077 != 0) {
			return nil, fmt.Errorf("child requires private installed directories")
		}
	}
	if _, e = os.Lstat(filepath.Join(app, "upgrade.pending")); !os.IsNotExist(e) {
		return nil, fmt.Errorf("pending upgrade or invalid journal path")
	}
	v, e := loadManagedConfig(path)
	if e != nil {
		return nil, e
	}
	if v["LB_HUB_DATA"] != data {
		return nil, fmt.Errorf("child data directory override refused")
	}
	for _, key := range []string{"LB_HUB_LAN_LISTEN", "LB_HUB_LAN_CIDR", "LB_HUB_LAN_TOKEN", "LB_HUB_LAN_CERT", "LB_HUB_LAN_KEY"} {
		if v[key] != "" {
			return nil, fmt.Errorf("child mode is loopback only")
		}
	}
	return v, nil
}

// A dedicated parent pipe carries one 32-byte hex token plus newline.
// Closing stdin or sending further data cancels the service.
func childPipe(parent context.Context, r io.Reader) (context.Context, context.CancelFunc, string, error) {
	ctx, cancel := context.WithCancel(parent)
	type result struct {
		token string
		err   error
	}
	ready := make(chan result, 1)
	go func() {
		var raw [65]byte
		_, e := io.ReadFull(r, raw[:])
		if e != nil || raw[64] != '\n' {
			ready <- result{err: fmt.Errorf("invalid child pipe handshake")}
			cancel()
			return
		}
		token := string(raw[:64])
		decoded, e := hex.DecodeString(token)
		if e != nil || len(decoded) != 32 || hex.EncodeToString(decoded) != token {
			ready <- result{err: fmt.Errorf("invalid child token")}
			cancel()
			return
		}
		ready <- result{token: token}
		var extra [1]byte
		_, _ = r.Read(extra[:])
		cancel()
	}()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case <-parent.Done():
		cancel()
		return nil, nil, "", parent.Err()
	case <-timer.C:
		cancel()
		return nil, nil, "", fmt.Errorf("child pipe handshake timeout")
	case v := <-ready:
		if v.err != nil {
			cancel()
			return nil, nil, "", v.err
		}
		return ctx, cancel, v.token, nil
	}
}
func runChild(parent context.Context, path string, r io.Reader) error {
	v, e := childValues(path)
	if e != nil {
		return e
	}
	ctx, cancel, token, e := childPipe(parent, r)
	if e != nil {
		return e
	}
	defer cancel()
	if token == v["LB_HUB_TOKEN"] || token == v["LB_HUB_FACTOR_ADMIN_TOKEN"] {
		return fmt.Errorf("child token must be independent")
	}
	v["LB_HUB_TOKEN"] = token
	if _, e = validateManagedValues(v); e != nil {
		return e
	}
	if e = ctx.Err(); e != nil {
		return e
	}
	// The SDK's initial context creation is not context-aware. Even if
	// it hangs after parent death, do not leave a detached owner forever.
	finished := make(chan struct{})
	defer close(finished)
	go func() {
		select {
		case <-finished:
			return
		case <-ctx.Done():
		}
		timer := time.NewTimer(20 * time.Second)
		defer timer.Stop()
		select {
		case <-finished:
			return
		case <-timer.C:
			os.Exit(1)
		}
	}()
	return runRuntime(ctx, func(k string) string { return v[k] }, cliQuoteFactory, nil)
}
