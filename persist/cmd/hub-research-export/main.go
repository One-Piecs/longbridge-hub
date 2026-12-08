// hub-research-export exports one explicitly pinned offline display bundle.
package main

import (
	"context"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/owner"
	"github.com/One-Piecs/longbridge-hub/v3/persist"
)

func run(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("hub-research-export", flag.ContinueOnError)
	dir := fs.String("data", "", "existing private archive directory (research.db)")
	id := fs.String("id", "", "exact archived snapshot ID")
	allowed := fs.Bool("permit-export", false, "confirm permission for this local export")
	if err := fs.Parse(args); err != nil {
		return err
	}
	b, err := hex.DecodeString(*id)
	if *dir == "" || !*allowed || err != nil || len(b) != 32 || hex.EncodeToString(b) != *id || fs.NArg() != 0 {
		return fmt.Errorf("require -data, exact -id and explicit -permit-export")
	}
	lock, err := owner.Acquire(*dir)
	if err != nil {
		return err
	}
	defer lock.Release()
	path := filepath.Join(*dir, "research.db")
	st, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !st.Mode().IsRegular() || st.Size() == 0 {
		return fmt.Errorf("require existing nonempty regular research.db")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	a, err := persist.OpenResearchArchive(ctx, path, 1024)
	if err != nil {
		return err
	}
	defer a.Close()
	r, err := a.Load(ctx, *id)
	if err != nil {
		return err
	}
	raw, err := r.EncodeDisplay(time.Now())
	if err != nil {
		return err
	}
	n, err := out.Write(raw)
	if err == nil && n != len(raw) {
		return io.ErrShortWrite
	}
	return err
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		log.Fatal(err)
	}
}
