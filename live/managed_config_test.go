package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestManagedConfig(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "new data")
	base := "LB_CLIENT_ID=example\nLB_HUB_TOKEN=private-token-123456\nLB_HUB_DATA="+dir+"\nLB_HUB_PERSIST=0\n"
	if _, err := readManagedConfig(strings.NewReader(base)); err != nil {
		t.Fatal(err)
	}
	for _, extra := range []string{"LB_HUB_TOKEN=duplicate\n", "UNKNOWN=x\n", "LB_HUB_QUOTE_REQUESTS=-1\n", "LB_HUB_FACTOR_ADMIN_TOKEN=unauthorized\n", "export LB_CLIENT_ID=x\n", "LB_HUB_DATA_SCOPE= x\n", strings.Repeat("#x\n",6000)} {
		if _, err := readManagedConfig(strings.NewReader(base+extra)); err == nil {
			t.Fatal("invalid managed configuration accepted")
		}
	}
	if _, err := readManagedConfig(strings.NewReader(base+"LB_HUB_QUOTE_REQUESTS=0\nLB_HUB_EVENT_STARTS=0\n")); err != nil { t.Fatal(err) }
	path := filepath.Join(t.TempDir(), "hub.env")
	if err := os.WriteFile(path, []byte(base), 0600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := runManaged(path,true,&out); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(),"private-token") || !strings.Contains(out.String(),`"provider_checked":false`) {
		t.Fatal("unexpected doctor output")
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatal("doctor created data directory")
	}
}
