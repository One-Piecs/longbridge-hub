package main

import (
	"context"
	"encoding/json"
	"flag"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/persist"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
	"log"
	"os"
)

func main() {
	path := flag.String("db", "data/demo.db", "synthetic database")
	flag.Parse()
	s, e := persist.Open(*path)
	if e != nil {
		log.Fatal(e)
	}
	defer s.Close()
	ctx := context.Background()
	d := storage.Dataset{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Source: "synthetic-demo", Scope: "local", Basis: "v1"}
	t := int64(1700000000000)
	end := t + 60000
	yes := true
	o := storage.Observation{Bar: hub.Bar{OpenAt: t, CloseAt: &end, Open: "100", High: "102", Low: "99", Close: "101", Volume: 1, Confirmed: &yes}, ReceivedAt: end}
	if _, e = s.Put(ctx, d, []storage.Observation{o}); e != nil {
		log.Fatal(e)
	}
	rows, e := s.Read(ctx, d, 0, end+1, 0, 100)
	if e != nil {
		log.Fatal(e)
	}
	if e = json.NewEncoder(os.Stdout).Encode(map[string]any{"source": "synthetic-demo", "coverage": "unknown", "bars": rows}); e != nil {
		log.Fatal(e)
	}
}
