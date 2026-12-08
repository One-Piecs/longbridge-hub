package persist

import (
	"context"
	"errors"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/One-Piecs/longbridge-hub/v3/historyapi"
	"github.com/One-Piecs/longbridge-hub/v3/historyclient"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestConsumerCheckpointResume(t *testing.T) {
	ctx := context.Background()
	s, market := openStore(t)
	d := testDataset
	if _, err := s.Put(ctx, d, []storage.Observation{obs(20, "11", 100)}); err != nil {
		t.Fatal(err)
	}
	cfg := historyapi.Config{Token: "synthetic-test-token", Source: d.Source, Scope: d.Scope, Basis: d.Basis}
	h, err := historyapi.New(s, nil, cfg)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	defer srv.Close()
	client, err := historyclient.New(srv.URL, cfg.Token, 100)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	p, err := client.Load(ctx, d, storage.Interval{Start: 10, End: 100})
	if err != nil || len(p.Bars) != 1 {
		t.Fatal(p, err)
	}
	path := filepath.Join(t.TempDir(), "consumer.db")
	c, err := OpenCheckpoint(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, ok, err := c.Load(ctx); err != nil || ok {
		t.Fatal(ok, err)
	}
	if err = c.Save(ctx, "", p); err != nil {
		t.Fatal(err)
	}
	if err = c.Save(ctx, "", p); !errors.Is(err, ErrCheckpointConflict) {
		t.Fatal(err)
	}
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
	c, err = OpenCheckpoint(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	saved, ok, err := c.Load(ctx)
	if err != nil || !ok || !reflect.DeepEqual(saved, p) {
		t.Fatal(saved, ok, err)
	}
	if _, err = s.Put(ctx, d, []storage.Observation{obs(20, "12", 101)}); err != nil {
		t.Fatal(err)
	}
	next, more, err := client.Poll(ctx, saved)
	if err != nil || more || next.Bars[0].Bar.Close != "12" || next.Cursor == saved.Cursor {
		t.Fatal(next, more, err)
	}
	if err = c.Save(ctx, saved.Cursor, next); err != nil {
		t.Fatal(err)
	}
	if err = c.Save(ctx, saved.Cursor, p); !errors.Is(err, ErrCheckpointConflict) {
		t.Fatal(err)
	}
	if err = c.Save(ctx, next.Cursor, p); !errors.Is(err, ErrCheckpointConflict) {
		t.Fatal(err)
	}
	if got, ok, err := c.Load(ctx); err != nil || !ok || !reflect.DeepEqual(next, got) {
		t.Fatal(got, ok, err)
	}
	if wrong, err := OpenCheckpoint(ctx, market); err == nil {
		wrong.Close()
		t.Fatal("market database accepted")
	}
	if _, err = s.RotateDatabaseIdentity(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, err = client.Poll(ctx, next); !errors.Is(err, historyclient.ErrResync) {
		t.Fatal(err)
	}
	fresh, err := client.Load(ctx, d, p.Interval)
	if err != nil || fresh.Cursor == next.Cursor {
		t.Fatal(fresh, err)
	}
	if err = c.Save(ctx, next.Cursor, fresh); err != nil {
		t.Fatal(err)
	}
}
