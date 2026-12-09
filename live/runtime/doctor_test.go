package runtime

import (
	"bytes"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDoctorOffline(t *testing.T) {
	env := map[string]string{"LB_CLIENT_ID": "private-client", "LB_HUB_TOKEN": "private-token-123456"}
	get := func(k string) string { return env[k] }
	var out bytes.Buffer
	if err := doctor(get, &out); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), "private-") || !strings.Contains(out.String(), `"provider_checked":false`) {
		t.Fatalf("unexpected output: %s", out.String())
	}
	env["LB_HUB_PERSIST"] = "1"
	if err := doctor(get, &out); err == nil {
		t.Fatal("missing retention/budget accepted")
	}
	env["LB_HUB_PERSIST_ALLOWED"] = "1"
	env["LB_HUB_DATA_SCOPE"] = "local-scope"
	env["LB_HUB_HISTORY_REQUESTS"] = "6"
	env["LB_HUB_HISTORY_SYMBOLS"] = "3"
	env["LB_HUB_HISTORY_WINDOW"] = "30s"
	dir := filepath.Join(t.TempDir(), "new")
	env["LB_HUB_DATA"] = dir
	out.Reset()
	if err := doctor(get, &out); err != nil || !strings.Contains(out.String(), `"database":"not_created"`) {
		t.Fatalf("new directory: %v %s", err, out.String())
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatal("doctor created directory")
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "market.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("CREATE TABLE store_identity(singleton INTEGER PRIMARY KEY, database_id TEXT); INSERT INTO store_identity VALUES(1,'0123456789abcdef0123456789abcdef'); PRAGMA user_version=6"); err != nil {
		db.Close()
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err := doctor(get, &out); err != nil || !strings.Contains(out.String(), `"database":"schema_identity_checked"`) {
		t.Fatalf("schema check: %v %s", err, out.String())
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("doctor changed database")
	}
	if err := os.WriteFile(path+"-wal", nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := doctor(get, &out); err == nil {
		t.Fatal("sidecar accepted")
	}
	if err := os.Remove(path + "-wal"); err != nil {
		t.Fatal(err)
	}
	db, err = sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("PRAGMA user_version=5"); err != nil {
		db.Close()
		t.Fatal(err)
	}
	db.Close()
	if err := doctor(get, &out); err == nil {
		t.Fatal("old schema accepted")
	}
}
