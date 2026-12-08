package adjustment

import (
	"errors"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

func TestRegisteredProjectionCausal(t *testing.T) {
	f, rows := fixture()
	_, basis, err := normalize(f)
	if err != nil {
		t.Fatal(err)
	}
	r := Record{ID: 1, Basis: basis, RegisteredAt: 300000, Factors: f}
	if _, err = r.Project(f.Raw, f.Interval, rows, time.UnixMilli(299999)); !errors.Is(err, hub.ErrInvalid) {
		t.Fatal(err)
	}
	v, err := r.Project(f.Raw, f.Interval, rows, time.UnixMilli(300000))
	if err != nil || v.Dataset.Basis != basis || v.Bars[0].KnownAt != 300000 || v.Bars[0].Raw.CommitID != 7 {
		t.Fatal(v, err)
	}
	r.Basis = "wrong"
	if _, err = r.Project(f.Raw, f.Interval, rows, time.UnixMilli(300000)); !errors.Is(err, hub.ErrInvalid) {
		t.Fatal(err)
	}
}
