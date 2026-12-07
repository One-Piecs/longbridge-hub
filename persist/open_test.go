package persist

import (
	"context"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
	"path/filepath"
	"testing"
)

func TestPersistenceRevisionAndOutbox(t *testing.T) {
	ctx := context.Background()
	p := filepath.Join(t.TempDir(), "market.db")
	s, e := Open(p)
	if e != nil {
		t.Fatal(e)
	}
	d := storage.Dataset{Symbol: "US:AAPL", Period: "1m", Session: "regular", Adjustment: "none", Source: "synthetic-demo", Scope: "local", Basis: "v1"}
	o := storage.Observation{Bar: hub.Bar{OpenAt: 10, Open: "10", High: "12", Low: "9", Close: "11", Volume: 1}, ReceivedAt: 100}
	c1, e := s.Put(ctx, d, []storage.Observation{o, o})
	if e != nil || c1 <= 0 {
		t.Fatalf("put %d %v", c1, e)
	}
	o.Bar.Close = "12"
	o.ReceivedAt = 101
	c2, e := s.Put(ctx, d, []storage.Observation{o})
	if e != nil || c2 <= c1 {
		t.Fatalf("rev %d %v", c2, e)
	}
	if e = s.Close(); e != nil {
		t.Fatal(e)
	}
	s, e = Open(p)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	a, e := s.Read(ctx, d, 0, 20, c1, 100)
	if e != nil || len(a) != 1 || a[0].Bar.Close != "11" {
		t.Fatalf("old %+v %v", a, e)
	}
	b, e := s.Read(ctx, d, 0, 20, c2, 100)
	if e != nil || len(b) != 1 || b[0].Bar.Close != "12" {
		t.Fatalf("new %+v %v", b, e)
	}
	ev, e := s.Events(ctx, 0, 100)
	if e != nil || len(ev) != 2 || ev[1].Type != "bar.revised" {
		t.Fatalf("events %+v %v", ev, e)
	}
	resume, e := s.Events(ctx, ev[0].ID, 100)
	if e != nil || len(resume) != 1 || resume[0].ID != ev[1].ID {
		t.Fatal("resume")
	}
	d.Session = "all"
	a, e = s.Read(ctx, d, 0, 20, 0, 100)
	if e != nil || len(a) != 0 {
		t.Fatal("mixed dataset")
	}
}
