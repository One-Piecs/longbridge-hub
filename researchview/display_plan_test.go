package researchview

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

func TestDisplayPlanBinding(t *testing.T) {
	a := displayFixture(t)
	var env snapshotEnvelope
	if err := json.Unmarshal(a.Snapshot.Bytes(), &env); err != nil {
		t.Fatal(err)
	}
	spec := env.Spec
	spec.AsOf++
	spec.Pin.EventID++
	spec.Pin.CommitID++
	spec.Rows[0].Bar.Open = "10.000000000000002"
	spec.Rows[0].Revision++
	spec.Rows[0].CommitID = spec.Pin.CommitID
	spec.Rows[0].ReceivedAt++
	next, err := Seal(spec)
	if err != nil {
		t.Fatal(err)
	}
	b := ArchivedSnapshot{next, a.SavedAt + 1}
	reader := timelineReader{a.Snapshot.ID(): a, b.Snapshot.ID(): b}
	ids := []string{a.Snapshot.ID(), b.Snapshot.ID()}
	at := time.UnixMilli(b.SavedAt)
	plan, err := PlanDisplayTimeline(context.Background(), reader, ids, at)
	if err != nil || plan.Version != 2 || len(plan.Steps) != 2 || plan.Steps[1].Plan.Reason != "observations_changed" {
		t.Fatal(plan, err)
	}
	for i, r := range []ArchivedSnapshot{a, b} {
		raw, err := r.EncodeDisplay(at)
		if err != nil {
			t.Fatal(err)
		}
		h := sha256.Sum256(raw)
		if plan.Steps[i].DisplaySHA256 != hex.EncodeToString(h[:]) {
			t.Fatal("digest mismatch")
		}
		if os.Getenv("UPDATE_DISPLAY_PLAN_FIXTURE") == "1" && i == 1 {
			if err = os.WriteFile("testdata/display-revised-v1.json", raw, 0600); err != nil {
				t.Fatal(err)
			}
		}
	}
	raw, err := json.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	if os.Getenv("UPDATE_DISPLAY_PLAN_FIXTURE") == "1" {
		if err = os.WriteFile("testdata/display-plan-v2.json", raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	gold, err := os.ReadFile("testdata/display-plan-v2.json")
	if err != nil || string(raw) != string(gold) {
		t.Fatal("plan fixture drift", err)
	}
	revised, err := os.ReadFile("testdata/display-revised-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	h := sha256.Sum256(revised)
	if hex.EncodeToString(h[:]) != plan.Steps[1].DisplaySHA256 {
		t.Fatal("revised fixture drift")
	}
	v1, err := PlanTimeline(context.Background(), reader, ids, at)
	if err != nil || v1.Version != 1 || v1.Steps[0].DisplaySHA256 != "" {
		t.Fatal(v1, err)
	}
	plain, err := Seal(snapshotFixture())
	if err != nil {
		t.Fatal(err)
	}
	reader[plain.ID()] = ArchivedSnapshot{plain, a.SavedAt}
	if p, err := PlanDisplayTimeline(context.Background(), reader, []string{plain.ID()}, at); !errors.Is(err, hub.ErrUnsupported) || p.Steps != nil {
		t.Fatal(p, err)
	}
	if p, err := PlanDisplayTimeline(context.Background(), reader, ids, time.UnixMilli(a.SavedAt)); !errors.Is(err, ErrSnapshotUnavailable) || p.Steps != nil {
		t.Fatal(p, err)
	}
}
