// hub-factor-import registers owner-supplied factor evidence offline or through an explicitly authorized running Hub.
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

	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"github.com/One-Piecs/longbridge-hub/v3/owner"
	"github.com/One-Piecs/longbridge-hub/v3/persist"
)

func run(args []string, out, stderr io.Writer) error {
	fs := flag.NewFlagSet("hub-factor-import", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := fs.String("data", "", "existing private owner data directory (offline only)")
	endpoint := fs.String("hub", "", "explicit HTTP loopback Hub endpoint (online only)")
	path := fs.String("file", "", "trusted FactorSet JSON (not a registered record)")
	pin := fs.String("sha256", "", "independently verified exact source file digest")
	permit := fs.Bool("permit-import", false, "confirm factor authority and local retention rights")
	scope := fs.String("scope", "", "explicit expected raw dataset scope")
	source := fs.String("factor-source", "", "explicit expected factor source")
	if e := fs.Parse(args); e != nil {
		return e
	}
	if fs.NArg() != 0 || !*permit || (*dir == "") == (*endpoint == "") || *path == "" || *scope == "" || *source == "" || len(*pin) != 64 {
		return fmt.Errorf("require exactly one of -data or -hub, plus -file, -sha256, -scope, -factor-source and -permit-import")
	}
	if *dir != "" {
		st, e := os.Lstat(*dir)
		if e != nil {
			return e
		}
		if !st.IsDir() {
			return fmt.Errorf("require existing private owner directory")
		}
	}
	st, e := os.Lstat(*path)
	if e != nil {
		return e
	}
	if !st.Mode().IsRegular() || st.Size() <= 0 || st.Size() > 1<<20 {
		return fmt.Errorf("invalid factor input file")
	}
	f, e := os.Open(*path)
	if e != nil {
		return e
	}
	raw, e := io.ReadAll(io.LimitReader(f, (1<<20)+1))
	f.Close()
	if e != nil {
		return e
	}
	h := sha256.Sum256(raw)
	if len(raw) > 1<<20 || hex.EncodeToString(h[:]) != *pin {
		return fmt.Errorf("factor file digest mismatch")
	}
	var factors adjustment.FactorSet
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if dec.Decode(&factors) != nil || dec.Decode(new(any)) != io.EOF || factors.Raw.Scope != *scope || factors.Source != *source {
		return fmt.Errorf("factor input or identity mismatch")
	}
	now := time.Now()
	view, e := adjustment.ProjectForward(factors, factors.Raw, factors.Interval, nil, now)
	if e != nil {
		return e
	}
	if *endpoint != "" {
		receipt, e := submitFactor(*endpoint, os.Getenv("LB_HUB_FACTOR_ADMIN_TOKEN"), raw, *pin, view)
		if e != nil {
			return e
		}
		return writeReceipt(receipt, out, stderr)
	}
	lock, e := owner.Acquire(*dir)
	if e != nil {
		return e
	}
	defer lock.Release()
	dbPath := filepath.Join(*dir, "factors.db")
	if st, e = os.Lstat(dbPath); e == nil && !st.Mode().IsRegular() {
		return fmt.Errorf("invalid registry path")
	} else if e != nil && !os.IsNotExist(e) {
		return e
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	reg, e := persist.OpenFactorRegistry(ctx, dbPath, 1024)
	if e != nil {
		return e
	}
	defer reg.Close()
	rec, e := reg.Register(ctx, factors)
	if e != nil {
		return e
	}
	raw, e = json.Marshal(rec)
	if e != nil {
		return e
	}
	return writeReceipt(raw, out, stderr)
}

func writeReceipt(raw []byte, out, stderr io.Writer) error {
	if len(raw) > 1<<20 {
		return fmt.Errorf("registered record exceeds export capacity")
	}
	n, e := out.Write(raw)
	if e != nil {
		return e
	}
	if n != len(raw) {
		return io.ErrShortWrite
	}
	h := sha256.Sum256(raw)
	_, e = fmt.Fprintf(stderr, "factor_sha256=%s\n", hex.EncodeToString(h[:]))
	return e
}
func main() {
	if e := run(os.Args[1:], os.Stdout, os.Stderr); e != nil && e != flag.ErrHelp {
		log.Fatal(e)
	}
}
