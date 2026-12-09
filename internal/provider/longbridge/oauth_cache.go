package longbridge

import (
	"context"
	"encoding/json"
	"errors"
	hubconfig "github.com/One-Piecs/longbridge-hub/v3/internal/config"
	"github.com/longbridge/openapi-go/oauth"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

var ErrAuthRequired = errors.New("auth_required")

// SDK v0.33.0 has no load-only Build. Inspect its documented cache shape
// without exposing token values, then use an already-canceled context for
// Build's local, unexpired cache branch. A changed cache cannot trigger
// an interactive authorization or refresh request with a live context.
// In the rare race the SDK may briefly bind its callback listener, but
// no authorization URL is emitted and the canceled flow terminates.
func CachedOAuthUsable(home, id string, now time.Time) bool {
	if !hubconfig.ValidOAuthClientID(id) || !filepath.IsAbs(home) {
		return false
	}
	path := home
	for _, part := range []string{".longbridge", "openapi", "tokens"} {
		path = filepath.Join(path, part)
		s, e := os.Lstat(path)
		if e != nil || !s.IsDir() || s.Mode()&os.ModeSymlink != 0 {
			return false
		}
	}
	path = filepath.Join(path, id)
	s, e := os.Lstat(path)
	if e != nil || !s.Mode().IsRegular() || s.Size() > 32768 || s.Size() == 0 || (runtime.GOOS != "windows" && s.Mode().Perm()&0077 != 0) {
		return false
	}
	f, e := os.Open(path)
	if e != nil {
		return false
	}
	defer f.Close()
	b, e := io.ReadAll(io.LimitReader(f, 32769))
	if e != nil || len(b) > 32768 {
		return false
	}
	var v struct {
		AccessToken string `json:"access_token"`
		ExpiresAt   int64  `json:"expires_at"`
	}
	return json.Unmarshal(b, &v) == nil && strings.TrimSpace(v.AccessToken) != "" && v.ExpiresAt > now.Unix()
}
func LoadCachedOAuth(id string, now time.Time) (*oauth.OAuth, error) {
	home, e := os.UserHomeDir()
	if e != nil || !CachedOAuthUsable(home, id, now) {
		return nil, ErrAuthRequired
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	o := oauth.New(id).OnOpenURL(func(string) {})
	if e = o.Build(ctx); e != nil {
		return nil, ErrAuthRequired
	}
	return o, nil
}
