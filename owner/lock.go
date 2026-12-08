// Package owner enforces one Hub owner process per data directory.
package owner

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

var ErrHeld = errors.New("owner lock held by another process")

// Lock is an OS advisory lock on <dir>/owner.lock. The OS drops it when the
// process exits, so a crash never leaves a stale lock.
type Lock struct{ f *os.File }

// Acquire takes the lock without waiting. It returns ErrHeld when another
// process, or another Lock in this process, already holds it.
func Acquire(dir string) (*Lock, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, "owner.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err = tryLock(f); err != nil {
		f.Close()
		return nil, err
	}
	// The pid is a diagnostic only. The lock, not the file content, is the authority.
	_ = f.Truncate(0)
	_, _ = fmt.Fprintf(f, "%d\n", os.Getpid())
	return &Lock{f}, nil
}

// Release is idempotent.
func (l *Lock) Release() error {
	if l == nil || l.f == nil {
		return nil
	}
	f := l.f
	l.f = nil
	unlock(f)
	return f.Close()
}
