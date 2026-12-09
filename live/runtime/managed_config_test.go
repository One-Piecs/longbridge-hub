package runtime

import (
	"bytes"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestManagedConfig(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "new data")
	base := "LB_CLIENT_ID=example\nLB_HUB_TOKEN=private-token-123456\nLB_HUB_DATA=" + dir + "\nLB_HUB_PERSIST=0\n"
	if _, err := readManagedConfig(strings.NewReader(base)); err != nil {
		t.Fatal(err)
	}
	for _, extra := range []string{"LB_HUB_TOKEN=duplicate\n", "UNKNOWN=x\n", "LB_HUB_QUOTE_REQUESTS=-1\n", "LB_HUB_FACTOR_ADMIN_TOKEN=unauthorized\n", "export LB_CLIENT_ID=x\n", "LB_HUB_DATA_SCOPE= x\n", strings.Repeat("#x\n", 6000)} {
		if _, err := readManagedConfig(strings.NewReader(base + extra)); err == nil {
			t.Fatal("invalid managed configuration accepted")
		}
	}
	if _, err := readManagedConfig(strings.NewReader(base + "LB_HUB_QUOTE_REQUESTS=0\nLB_HUB_EVENT_STARTS=0\n")); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "hub.env")
	if err := os.WriteFile(path, []byte(base), 0600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := runManaged(path, true, &out); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), "private-token") || !strings.Contains(out.String(), `"provider_checked":false`) {
		t.Fatal("unexpected doctor output")
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatal("doctor created data directory")
	}
}

func TestLinuxInstalledConfigUsesFixedDataDirectory(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux installed layout")
	}
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("LB_HUB_DATA", filepath.Join(home, "wrong"))
	path := filepath.Join(home, ".config", "longbridge-hub-v3", "hub.env")
	if e := os.MkdirAll(filepath.Dir(path), 0700); e != nil {
		t.Fatal(e)
	}
	base := "LB_CLIENT_ID=fixture-client\nLB_HUB_TOKEN=synthetic-token-123\n"
	if e := os.WriteFile(path, []byte(base), 0600); e != nil {
		t.Fatal(e)
	}
	v, e := loadManagedConfig(path)
	if e != nil || v["LB_HUB_DATA"] != filepath.Join(home, ".longbridge-hub-v3") {
		t.Fatal(v, e)
	}
	if e = os.WriteFile(path, []byte(base+"LB_HUB_DATA="+filepath.Join(home, "other")+"\n"), 0600); e != nil {
		t.Fatal(e)
	}
	if _, e = loadManagedConfig(path); e == nil {
		t.Fatal("override accepted")
	}
	other := filepath.Join(home, "arbitrary.env")
	if e = os.WriteFile(other, []byte(base), 0600); e != nil {
		t.Fatal(e)
	}
	if _, e = loadManagedConfig(other); e == nil {
		t.Fatal("arbitrary config inherited data path")
	}
}
