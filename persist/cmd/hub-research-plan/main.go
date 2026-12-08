// hub-research-plan audits explicitly pinned archived replacements offline.
package main

import (
	"context"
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
	"github.com/One-Piecs/longbridge-hub/v3/researchview"
)

func run(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("hub-research-plan", flag.ContinueOnError)
	dir := fs.String("data", "", "existing private archive directory (research.db)")
	list := fs.String("ids", "", "comma-separated exact archive IDs in registration order")
	cutoff := fs.Int64("as-of-ms", 0, "explicit evaluation cutoff (Unix ms)")
	display := fs.Bool("display", false, "bind exact portable display digests (v2)")
	permitted := fs.Bool("permit-export", false, "confirm permission for local metadata export")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *dir == "" || !*permitted || *cutoff <= 0 || *cutoff > time.Now().UnixMilli() || fs.NArg() != 0 || len(*list) > 65*researchview.MaxTimelineSteps {
		return fmt.Errorf("require -data, -ids, -as-of-ms and explicit -permit-export")
	}
	ids := strings.Split(*list, ",")
	if len(ids) > researchview.MaxTimelineSteps {
		return fmt.Errorf("too many archive IDs")
	}
	for _, id := range ids {
		b, err := hex.DecodeString(id)
		if err != nil || len(b) != 32 || hex.EncodeToString(b) != id {
			return fmt.Errorf("invalid archive ID")
		}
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
	plan := researchview.PlanTimeline
	if *display {
		plan = researchview.PlanDisplayTimeline
	}
	v, err := plan(ctx, a, ids, time.UnixMilli(*cutoff))
	if err != nil {
		return err
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	if err = ctx.Err(); err != nil {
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
