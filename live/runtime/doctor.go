package runtime

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

)

// doctor is an offline preflight, never a provider or readiness probe.
// Existing databases are read only when no SQLite sidecars are present.
const doctorSchemaVersion = 6

type doctorReport struct {
	Mode            string `json:"mode"`
	Persistence     bool   `json:"persistence"`
	Database        string `json:"database"`
	SchemaVersion   int    `json:"schema_version,omitempty"`
	ExpectedSchema  int    `json:"expected_schema"`
	MinuteRefreshConfigured bool `json:"minute_refresh_configured"`
	ProviderChecked bool   `json:"provider_checked"`
	ClientIDConfigured bool `json:"client_id_configured"`
	UpstreamProxyConfigured bool `json:"upstream_proxy_configured"`
	LANConfigured bool `json:"lan_configured"`
}

func doctor(getenv func(string) string, out io.Writer) error {
	token, id := getenv("LB_HUB_TOKEN"), getenv("LB_CLIENT_ID")
	if len(token) < 16 {
		return fmt.Errorf("require LB_HUB_TOKEN of at least 16 characters")
	}
	if id!=""&&!validOAuthClientID(id){return fmt.Errorf("invalid LB_CLIENT_ID")}
	proxy,err:=readUpstreamProxy(getenv);if err!=nil{return err}
	lan,err:=readLAN(getenv);if err!=nil{return err}
	if _, err := readQuotePolicy(getenv); err != nil {
		return err
	}
	pc, err := readPersistenceConfig(getenv, token)
	if err != nil {
		return err
	}
	mc,err:=readMinuteRefresh(getenv,pc)
	if err!=nil{return err}
	r := doctorReport{LANConfigured:lan!=nil,UpstreamProxyConfigured:proxy!=nil,ClientIDConfigured:id!="",MinuteRefreshConfigured:len(mc.Targets)>0,Mode: "offline_preflight", Persistence: pc.enabled, Database: "disabled", ExpectedSchema: doctorSchemaVersion}
	if pc.enabled {
		dir := getenv("LB_HUB_DATA")
		if dir == "" {
			base, err := os.UserConfigDir()
			if err != nil {
				return fmt.Errorf("set LB_HUB_DATA")
			}
			dir = filepath.Join(base, "longbridge-hub-v3")
		}
		if !filepath.IsAbs(dir) {
			return fmt.Errorf("LB_HUB_DATA must be absolute for offline preflight")
		}
		st, err := os.Lstat(dir)
		switch {
		case os.IsNotExist(err):
			r.Database = "not_created"
		case err != nil || !st.IsDir() || st.Mode()&os.ModeSymlink != 0:
			return fmt.Errorf("require a real data directory")
		default:
			if runtime.GOOS != "windows" && st.Mode().Perm()&0077 != 0 {
				return fmt.Errorf("data directory permissions are not private")
			}
			path := filepath.Join(dir, "market.db")
			for _, suffix := range []string{"-wal", "-shm", "-journal"} {
				if _, err := os.Lstat(path + suffix); !os.IsNotExist(err) {
					return fmt.Errorf("SQLite sidecar present or inaccessible; stop owner and use verified offline backup")
				}
			}
			st, err := os.Lstat(path)
			switch {
			case os.IsNotExist(err):
				r.Database = "not_created"
			case err != nil || !st.Mode().IsRegular() || st.Size() == 0:
				return fmt.Errorf("market.db is not a nonempty regular file")
			default:
				if runtime.GOOS != "windows" && st.Mode().Perm()&0077 != 0 {
					return fmt.Errorf("market.db permissions are not private")
				}
				// immutable is only safe for a known quiescent copy; the caller
				// must stop all writers. This does not claim an owner lock.
				p := filepath.ToSlash(path)
				if runtime.GOOS == "windows" && !strings.HasPrefix(p, "/") {
					p = "/" + p
				}
				u := url.URL{Scheme: "file", Path: p, RawQuery: "mode=ro&immutable=1"}
				// The live package already imports persist, which registers the SQLite driver.
				db, err := sql.Open("sqlite", u.String())
				if err != nil {
					return fmt.Errorf("cannot open offline market database")
				}
				defer db.Close()
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&r.SchemaVersion); err != nil {
					return fmt.Errorf("cannot read market schema")
				}
				if r.SchemaVersion != doctorSchemaVersion {
					return fmt.Errorf("market schema %d differs from expected %d; no automatic migration authorized", r.SchemaVersion, doctorSchemaVersion)
				}
				var dbID string
				if err := db.QueryRowContext(ctx, "SELECT database_id FROM store_identity WHERE singleton=1").Scan(&dbID); err != nil || len(dbID) != 32 || strings.Trim(dbID, "0123456789abcdef") != "" {
					return fmt.Errorf("invalid market database identity")
				}
				r.Database = "schema_identity_checked"
			}
		}
	}
	return json.NewEncoder(out).Encode(r)
}
