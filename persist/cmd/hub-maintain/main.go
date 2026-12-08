// hub-maintain performs explicit, offline cursor identity maintenance.
package main

import (
	"context"
	"encoding/json"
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
	fs := flag.NewFlagSet("hub-maintain", flag.ContinueOnError)
	dir := fs.String("data", "", "existing local data directory (market.db)")
	rotate := fs.Bool("rotate-identity", false, "invalidate all database cursors after restore/fork")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *dir == "" || !*rotate || fs.NArg() != 0 {
		return fmt.Errorf("require -data and explicit -rotate-identity")
	}
	path := filepath.Join(*dir, "market.db")
	st, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !st.Mode().IsRegular() || st.Size() == 0 {
		return fmt.Errorf("require existing nonempty regular market.db")
	}
	lock, err := owner.Acquire(*dir)
	if err != nil {
		return err
	}
	defer lock.Release()
	s, err := persist.Open(path)
	if err != nil {
		return err
	}
	defer s.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	id, err := s.RotateDatabaseIdentity(ctx)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(struct {
		DatabaseID string `json:"database_id"`
		Resync     bool   `json:"resync_required"`
	}{id, true})
}
func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		log.Fatal(err)
	}
}
