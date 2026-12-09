package owner

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
)

// A process cannot own multiple V3 provider sessions, even with different
// data directories or explicitly configured lock paths. This also protects
// process-global SDK state until the isolated factory is available.
var providerHeld atomic.Bool

// DefaultProviderLockDir is independent of market data, tokens and ports.
// Standalone and native adapters must use this same per-user location.
// Other OS users, hosts and legacy binaries are outside this boundary.
func DefaultProviderLockDir() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil || !filepath.IsAbs(home) {
		return "", fmt.Errorf("absolute user home required for provider owner lock")
	}
	return filepath.Join(home, ".longbridge-hub-v3-provider"), nil
}

type ProviderLock struct {
	file *Lock
	once sync.Once
	err  error
}

// AcquireProvider is nonblocking. A nonempty dir adds cross-process exclusion
// via the same OS advisory lock primitive as the data owner. An empty dir is
// for synthetic internal sessions only, not an authorized production path.
func AcquireProvider(dir string) (*ProviderLock, error) {
	if dir != "" && !filepath.IsAbs(dir) {
		return nil, fmt.Errorf("provider owner directory must be absolute")
	}
	if !providerHeld.CompareAndSwap(false, true) {
		return nil, ErrHeld
	}
	p := &ProviderLock{}
	if dir != "" {
		file, err := Acquire(dir)
		if err != nil {
			providerHeld.Store(false)
			return nil, err
		}
		p.file = file
	}
	return p, nil
}

// Release is idempotent. Call only after all provider operations and cleanup
// have actually returned, including failed or cancelled initialization.
func (p *ProviderLock) Release() error {
	if p == nil {
		return nil
	}
	p.once.Do(func() {
		if p.file != nil {
			p.err = p.file.Release()
		}
		providerHeld.Store(false)
	})
	return p.err
}
