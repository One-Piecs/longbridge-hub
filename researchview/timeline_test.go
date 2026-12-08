package researchview

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

type timelineReader map[string]ArchivedSnapshot

func (r timelineReader) Load(_ context.Context, id string) (ArchivedSnapshot, error) {
	v, ok := r[id]
	if !ok {
		return ArchivedSnapshot{}, ErrSnapshotUnavailable
	}
	return v, nil
}

func TestTimelineExactRevisionAndAvailability(t *testing.T) {
	r := timelineReader{}
	ids := []string{}
	add := func(spec SnapshotSpec, saved int64) {
		t.Helper()
		s, e := Seal(spec)
		if e != nil {
			t.Fatal(e)
		}
		r[s.ID()] = ArchivedSnapshot{s, saved}
		ids = append(ids, s.ID())
	}
	s := snapshotFixture()
	add(s, 300000)
	s.AsOf++
	s.Pin.EventID++
	s.Pin.CommitID++
	add(s, 300001)
	s.AsOf++
	s.Pin.EventID++
	s.Pin.CommitID++
	s.Rows[0].Bar.Open = "10.000000000000002"
	s.Rows[0].Revision++
	s.Rows[0].CommitID = s.Pin.CommitID
	s.Rows[0].ReceivedAt++
	add(s, 300002)
	s.AsOf++
	s.Pin.DatabaseID = "fedcba9876543210fedcba9876543210"
	add(s, 300003)
	ctx := context.Background()
	at := time.UnixMilli(300003)
	v, e := PlanTimeline(ctx, r, ids, at)
	if e != nil || len(v.Steps) != 4 {
		t.Fatal(v, e)
	}
	a, b, c, d := v.Steps[0], v.Steps[1], v.Steps[2], v.Steps[3]
	if a.Plan.Reason != "initial" || a.Changes != nil || b.Plan.Action != "metadata_only" || b.Changes == nil || b.Changes.FirstOpenAt != nil || c.Plan.Reason != "observations_changed" || c.Plan.From != 60000 || c.Changes.Changed != 1 || *c.Changes.FirstOpenAt != 60000 || d.Plan.Reason != "database_changed" || d.Changes != nil {
		t.Fatal(v)
	}
	b.RawPin.EventID = 0
	again, e := PlanTimeline(ctx, r, ids, at)
	if e != nil || again.Steps[1].RawPin.EventID == 0 {
		t.Fatal(again, e)
	}
	stable, e := PlanTimeline(ctx, r, ids, at.Add(time.Hour))
	if e != nil || !reflect.DeepEqual(again, stable) {
		t.Fatal(stable, e)
	}
	for _, tc := range []struct {
		ids []string
		at  time.Time
		err error
	}{{ids, at.Add(-time.Millisecond), ErrSnapshotUnavailable}, {[]string{ids[1], ids[0]}, at, hub.ErrInvalid}, {[]string{ids[0], ids[0]}, at, hub.ErrInvalid}, {[]string{ids[0], "bad"}, at, hub.ErrInvalid}} {
		v, e := PlanTimeline(ctx, r, tc.ids, tc.at)
		if !errors.Is(e, tc.err) || v.Steps != nil {
			t.Fatal(v, e)
		}
	}
	// Newer registration cannot make an older cursor current.
	old := snapshotFixture()
	old.AsOf = s.AsOf + 1
	add(old, 300004)
	if v, e = PlanTimeline(ctx, r, []string{ids[2], ids[4]}, time.UnixMilli(300004)); !errors.Is(e, hub.ErrInvalid) || v.Steps != nil {
		t.Fatal(v, e)
	}
	// A DB rotation in between must not erase the earlier watermark.
	if v, e = PlanTimeline(ctx, r, []string{ids[2], ids[3], ids[4]}, time.UnixMilli(300004)); !errors.Is(e, hub.ErrInvalid) || v.Steps != nil {
		t.Fatal(v, e)
	}
	same := snapshotFixture()
	same.AsOf = s.AsOf + 2
	same.Rows[0].Bar.Close = "12"
	add(same, 300005)
	if v, e = PlanTimeline(ctx, r, []string{ids[0], ids[5]}, time.UnixMilli(300005)); !errors.Is(e, hub.ErrInvalid) || v.Steps != nil {
		t.Fatal(v, e)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if v, e = PlanTimeline(cancelled, r, ids, at); !errors.Is(e, context.Canceled) || v.Steps != nil {
		t.Fatal(v, e)
	}
}

func TestTimelineRowPresence(t *testing.T) {
	row := func(at int64, price string) Row {
		return Row{Bar: hub.Bar{OpenAt: at, Close: price}, Origin: storage.Observation{Revision: 1}}
	}
	a := []Row{row(10, "10"), row(20, "20"), row(40, "40")}
	b := []Row{row(20, "20"), row(30, "30"), row(40, "40.000000000000001")}
	v := rowChanges(a, b)
	if v.Added != 1 || v.Absent != 1 || v.Changed != 1 || v.FirstOpenAt == nil || *v.FirstOpenAt != 10 {
		t.Fatal(v)
	}
}
