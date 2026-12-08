package persist

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"os"
	"path/filepath"

	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
)

// OpenFactorRegistry opens a dedicated local factor database. The caller owns
// the private directory and must hold its exclusive owner lock, establish
// retention rights and supply evidence for every imported factor snapshot.
func OpenFactorRegistry(ctx context.Context, path string, maxVersions int) (*adjustment.Registry, error) {
	if path == "" || maxVersions < 1 || maxVersions > 1024 {
		return nil, errors.New("invalid factor registry configuration")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	if err = os.MkdirAll(filepath.Dir(abs), 0700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(abs, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = f.Close(); err != nil {
		return nil, err
	}
	u := url.URL{Scheme: "file", Path: filepath.ToSlash(abs)}
	if filepath.VolumeName(abs) != "" {
		u.Path = "/" + u.Path
	}
	q := u.Query()
	q.Add("_pragma", "busy_timeout(5000)")
	q.Add("_pragma", "synchronous(FULL)")
	u.RawQuery = q.Encode()
	db, err := sql.Open("sqlite", u.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	r, err := adjustment.OpenRegistry(ctx, db, maxVersions)
	if err != nil {
		db.Close()
		return nil, err
	}
	return r, nil
}
