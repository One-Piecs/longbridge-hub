// hub-factor-export exports a selected existing factor registry record.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/owner"
	"github.com/One-Piecs/longbridge-hub/v3/persist"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func run(args []string, out, stderr io.Writer) error {
	fs := flag.NewFlagSet("hub-factor-export", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := fs.String("data", "", "existing private directory containing factors.db")
	permit := fs.Bool("permit-export", false, "confirm permission to export this record")
	symbol := fs.String("symbol", "", "explicit dataset symbol")
	scope := fs.String("scope", "", "explicit data scope")
	source := fs.String("factor-source", "", "explicit factor source")
	basis := fs.String("basis", "", "optional exact forward factor basis")
	period := fs.String("period", "1m", "raw period (1m, 1d, 1w or 1M)")
	session := fs.String("session", "regular", "raw session (regular, or all for US 1m)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 || !*permit || *dir == "" || *symbol == "" || *scope == "" || *source == "" || (*period != "1m" && *period != "1d" && *period != "1w" && *period != "1M") {
		return fmt.Errorf("require -data, -symbol, -scope, -factor-source and -permit-export")
	}
	if *session != "regular" && !(*session == "all" && *period == "1m" && strings.HasSuffix(*symbol, ".US")) {
		return fmt.Errorf("unsupported factor session")
	}
	d := storage.Dataset{Symbol: *symbol, Period: *period, Session: *session, Adjustment: "none", Source: "longbridge", Scope: *scope, Basis: "date-v1"}
	if _, err := d.Key(); err != nil {
		return err
	}
	path := filepath.Join(*dir, "factors.db")
	st, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !st.Mode().IsRegular() || st.Size() == 0 {
		return fmt.Errorf("require existing nonempty regular factors.db")
	}
	lock, err := owner.Acquire(*dir)
	if err != nil {
		return err
	}
	defer lock.Release()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r, err := persist.OpenExistingFactorRegistryReadOnly(ctx, path)
	if err != nil {
		return err
	}
	defer r.Close()
	rec, err := r.SelectRecord(ctx, d, *source, *basis, time.Now())
	if err != nil {
		return err
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	if len(raw) > 1<<20 {
		return fmt.Errorf("record exceeds export capacity")
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	n, err := out.Write(raw)
	if err != nil {
		return err
	}
	if n != len(raw) {
		return io.ErrShortWrite
	}
	h := sha256.Sum256(raw)
	_, err = fmt.Fprintf(stderr, "factor_sha256=%s\n", hex.EncodeToString(h[:]))
	return err
}

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil && err != flag.ErrHelp {
		log.Fatal(err)
	}
}
