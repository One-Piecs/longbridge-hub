// Package config owns syntax and file layout, not service startup or SDK state.
package config

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
)

var minuteRefreshKeys = []string{"LB_HUB_MINUTE_REFRESH", "LB_HUB_MINUTE_SYMBOLS", "LB_HUB_MINUTE_CALENDAR_VERSION", "LB_HUB_MINUTE_INTERVAL", "LB_HUB_MINUTE_BATCHES", "LB_HUB_MINUTE_REPAIR"}
var clientIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

func ValidOAuthClientID(id string) bool { return clientIDPattern.MatchString(id) }
func Keys() []string                    { return append([]string(nil), managedKeys...) }
func MinuteRefreshKeys() []string       { return append([]string(nil), minuteRefreshKeys...) }

var managedKeys = append([]string{
	"LB_CLIENT_ID", "LB_HUB_TOKEN", "LB_HUB_DATA", "LB_HUB_PERSIST",
	"LB_HUB_SOCKS5_PROXY", "LB_HUB_UPSTREAM_PROXY",
	"LB_HUB_LAN_LISTEN", "LB_HUB_LAN_CIDR", "LB_HUB_LAN_TOKEN", "LB_HUB_LAN_CERT", "LB_HUB_LAN_KEY",
	"LB_HUB_PERSIST_ALLOWED", "LB_HUB_DATA_SCOPE", "LB_HUB_HISTORY_REQUESTS",
	"LB_HUB_HISTORY_SYMBOLS", "LB_HUB_HISTORY_WINDOW",
	"LB_HUB_FACTOR_SOURCE", "LB_HUB_FACTOR_IMPORT_ALLOWED", "LB_HUB_FACTOR_ADMIN_TOKEN",
	"LB_HUB_QUOTE_SYMBOLS", "LB_HUB_QUOTE_REQUESTS", "LB_HUB_QUOTE_CONCURRENT",
	"LB_HUB_EVENT_STARTS", "LB_HUB_EVENT_CONCURRENT", "LB_HUB_QUOTE_WINDOW", "LB_HUB_EVENT_LIFETIME",
}, minuteRefreshKeys...)

// The managed file is deliberately not a shell or general dotenv file.
func ReadManagedValues(r io.Reader) (map[string]string, error) {
	allowed := make(map[string]bool)
	for _, k := range managedKeys {
		allowed[k] = true
	}
	values := make(map[string]string)
	s := bufio.NewScanner(io.LimitReader(r, 16385))
	s.Buffer(make([]byte, 1024), 4096)
	total := 0
	for s.Scan() {
		line := s.Text()
		total += len(line) + 1
		if total > 16384 {
			return nil, fmt.Errorf("managed config too large")
		}
		if strings.TrimSpace(line) == "" || strings.HasPrefix(strings.TrimSpace(line), "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok || !allowed[k] {
			return nil, fmt.Errorf("unknown or malformed managed config key")
		}
		if _, ok := values[k]; ok {
			return nil, fmt.Errorf("duplicate managed config key")
		}
		if strings.ContainsAny(v, "\x00\r\n") || strings.TrimSpace(v) != v {
			return nil, fmt.Errorf("invalid managed config value")
		}
		values[k] = v
	}
	if err := s.Err(); err != nil {
		return nil, fmt.Errorf("cannot parse managed config")
	}
	return values, nil
}

func LoadManagedValues(path string) (map[string]string, error) {
	if !filepath.IsAbs(path) {
		return nil, fmt.Errorf("managed config path must be absolute")
	}
	st, err := os.Lstat(path)
	if err != nil || !st.Mode().IsRegular() || st.Size() > 16384 {
		return nil, fmt.Errorf("require regular bounded managed config file")
	}
	if runtime.GOOS != "windows" && st.Mode().Perm()&0077 != 0 {
		return nil, fmt.Errorf("managed config permissions are not private")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("cannot open managed config")
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil || !os.SameFile(st, opened) || !opened.Mode().IsRegular() || opened.Size() > 16384 || (runtime.GOOS != "windows" && opened.Mode().Perm()&0077 != 0) {
		return nil, fmt.Errorf("managed config changed while opening")
	}
	return ReadManagedValues(f)
}
func LoadInstalledValues(path string) (map[string]string, error) {
	values, err := LoadManagedValues(path)
	if err != nil {
		return nil, err
	}
	// Linux's original installed file leaves the data path to the unit.
	// Resolve it only for the exact standard installation, never for an
	// arbitrary env-file or from inherited environment.
	if runtime.GOOS == "linux" {
		home, e := os.UserHomeDir()
		if e == nil && filepath.IsAbs(home) && filepath.Clean(path) == filepath.Join(home, ".config", "longbridge-hub-v3", "hub.env") {
			want := filepath.Join(home, ".longbridge-hub-v3")
			if v := values["LB_HUB_DATA"]; v != "" && v != want {
				return nil, fmt.Errorf("installed V3 data path override refused")
			}
			values["LB_HUB_DATA"] = want
		}
	}
	return values, nil
}
