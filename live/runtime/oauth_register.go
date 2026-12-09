package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

const registrationEndpoint = "https://openapi.longbridge.com/oauth2/register"

func installedAuthConfig() (string, error) {
	var base string
	var err error
	if runtime.GOOS == "windows" {
		base = os.Getenv("LOCALAPPDATA")
	} else {
		base, err = os.UserConfigDir()
	}
	if err != nil || !filepath.IsAbs(base) {
		return "", fmt.Errorf("specify auth --env-file ABS_PATH")
	}
	return filepath.Join(base, "longbridge-hub-v3", "hub.env"), nil
}

func registerProductionClientWithProxy(ctx context.Context, proxy *url.URL) (string, error) {
	// SDK staging is deliberately not mixed with production registrations.
	if os.Getenv("LONGBRIDGE_ENV") == "staging" {
		return "", fmt.Errorf("automatic registration supports production only; configure a staging client explicitly")
	}
	client := upstreamHTTPClient(proxy, 30*time.Second)
	defer client.CloseIdleConnections()
	return registerClient(ctx, client, registrationEndpoint)
}

// No retry: a timeout may mean the remote client was created. Never expose
// response bodies, which may contain registration credentials.
func registerClient(ctx context.Context, client *http.Client, endpoint string) (string, error) {
	payload := map[string]any{
		"client_name":                "longbridge-hub-v3",
		"redirect_uris":              []string{"http://localhost:60355/callback"},
		"grant_types":                []string{"authorization_code", "refresh_token"},
		"response_types":             []string{"code"},
		"token_endpoint_auth_method": "none",
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return "", fmt.Errorf("cannot prepare client registration")
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("OAuth registration request failed; remote result may be unknown")
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("OAuth registration failed (HTTP %d)", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 65537))
	if err != nil || len(data) > 65536 {
		return "", fmt.Errorf("invalid OAuth registration response")
	}
	var result struct {
		ClientID string `json:"client_id"`
	}
	if json.Unmarshal(data, &result) != nil || !validOAuthClientID(result.ClientID) {
		return "", fmt.Errorf("OAuth registration response missing valid client ID")
	}
	return result.ClientID, nil
}

// Registration runs while the caller holds the data owner lock and reserved
// service port. The private config directory must be trusted and not edited
// concurrently. Preserve all bytes other than the empty client ID line.
func ensureManagedClient(ctx context.Context, path, dir string, register func(context.Context) (string, error)) (string, error) {
	values, err := loadManagedConfig(path)
	if err != nil {
		return "", err
	}
	if values["LB_HUB_DATA"] != dir {
		return "", fmt.Errorf("managed data directory changed")
	}
	if id := values["LB_CLIENT_ID"]; id != "" {
		return id, nil
	}
	parent := filepath.Dir(path)
	st, err := os.Lstat(parent)
	if err != nil || !st.IsDir() || st.Mode()&os.ModeSymlink != 0 ||
		(runtime.GOOS != "windows" && st.Mode().Perm()&0077 != 0) {
		return "", fmt.Errorf("registration requires a private real config directory")
	}
	original, err := readRegistrationConfig(path)
	if err != nil {
		return "", err
	}
	parsed, err := readManagedValues(bytes.NewReader(original))
	if err != nil || parsed["LB_CLIENT_ID"] != "" {
		return "", fmt.Errorf("managed config changed before registration")
	}
	// Require the same config validated above (including default Linux data).
	for k, v := range parsed {
		if k == "LB_HUB_DATA" && v == "" {
			continue
		}
		if values[k] != v {
			return "", fmt.Errorf("managed config changed before registration")
		}
	}
	for k, v := range values {
		if k != "LB_HUB_DATA" && parsed[k] != v {
			return "", fmt.Errorf("managed config changed before registration")
		}
	}
	// Revalidate the bytes' resolved data path rather than allowing a changed
	// explicit data path to be replaced by the installed fallback.
	if parsed["LB_HUB_DATA"] == "" {
		home, e := os.UserHomeDir()
		if runtime.GOOS != "linux" || e != nil || filepath.Clean(path) != filepath.Join(home, ".config", "longbridge-hub-v3", "hub.env") || dir != filepath.Join(home, ".longbridge-hub-v3") {
			return "", fmt.Errorf("managed data directory changed before registration")
		}
	}
	id, err := register(ctx)
	if err != nil {
		return "", err
	}
	if !validOAuthClientID(id) {
		return "", fmt.Errorf("invalid registered client ID")
	}
	// A new registration should never reuse an existing local SDK cache.
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("cannot check local SDK cache")
	}
	if _, err = os.Lstat(filepath.Join(home, ".longbridge", "openapi", "tokens", id)); !os.IsNotExist(err) {
		return "", fmt.Errorf("registered client ID collides with local cache or cache cannot be inspected")
	}
	lines := strings.Split(string(original), "\n")
	found := false
	for i, line := range lines {
		if strings.TrimSuffix(line, "\r") == "LB_CLIENT_ID=" {
			lines[i] = "LB_CLIENT_ID=" + id
			if strings.HasSuffix(line, "\r") {
				lines[i] += "\r"
			}
			found = true
		}
	}
	var updated string
	if found {
		updated = strings.Join(lines, "\n")
	} else {
		eol := "\n"
		if bytes.Contains(original, []byte("\r\n")) {
			eol = "\r\n"
		}
		updated = string(original)
		if len(updated) > 0 && !strings.HasSuffix(updated, "\n") {
			updated += eol
		}
		updated += "LB_CLIENT_ID=" + id + eol
	}
	if len(updated) > 16384 {
		return "", fmt.Errorf("updated config too large")
	}
	if _, err = readManagedValues(strings.NewReader(updated)); err != nil {
		return "", err
	}
	temp, err := os.CreateTemp(parent, ".hub-env-")
	if err != nil {
		return "", fmt.Errorf("cannot create private registration config")
	}
	defer os.Remove(temp.Name())
	defer temp.Close()
	if _, err = temp.WriteString(updated); err != nil {
		return "", fmt.Errorf("cannot write registration config")
	}
	if err = temp.Sync(); err != nil {
		return "", fmt.Errorf("cannot sync registration config")
	}
	if err = temp.Close(); err != nil {
		return "", fmt.Errorf("cannot close registration config")
	}
	current, err := readRegistrationConfig(path)
	if err != nil || !bytes.Equal(current, original) {
		return "", fmt.Errorf("managed config changed during registration; not overwritten")
	}
	if err = os.Rename(temp.Name(), path); err != nil {
		return "", fmt.Errorf("cannot replace managed config; remote registration may exist")
	}
	if runtime.GOOS != "windows" {
		d, e := os.Open(parent)
		if e != nil {
			return "", fmt.Errorf("registration config saved but directory sync failed")
		}
		e = d.Sync()
		d.Close()
		if e != nil {
			return "", fmt.Errorf("registration config saved but directory sync failed")
		}
	}
	return id, nil
}

func readRegistrationConfig(path string) ([]byte, error) {
	st, err := os.Lstat(path)
	if err != nil || !st.Mode().IsRegular() || st.Size() > 16384 ||
		(runtime.GOOS != "windows" && st.Mode().Perm()&0077 != 0) {
		return nil, fmt.Errorf("require bounded private managed config")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("cannot read managed config")
	}
	defer f.Close()
	now, err := f.Stat()
	if err != nil || !os.SameFile(st, now) {
		return nil, fmt.Errorf("managed config changed")
	}
	data, err := io.ReadAll(io.LimitReader(f, 16385))
	if err != nil || len(data) > 16384 {
		return nil, fmt.Errorf("cannot read bounded managed config")
	}
	return data, nil
}
