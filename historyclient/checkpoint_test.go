package historyclient

import (
	"errors"
	"reflect"
	"testing"

	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestCheckpointCodec(t *testing.T) {
	_, token := tokens(bigID, bigID)
	o, err := bar(20, bigID, bigID).observation()
	if err != nil {
		t.Fatal(err)
	}
	p := Checkpoint{Dataset: dataset, Interval: storage.Interval{Start: 10, End: 30}, Cursor: token, Bars: []storage.Observation{o}}
	raw, err := EncodeCheckpoint(p)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeCheckpoint(raw)
	if err != nil || !reflect.DeepEqual(p, got) {
		t.Fatal(got, err)
	}
	*got.Bars[0].Bar.CloseAt = 99
	if *p.Bars[0].Bar.CloseAt != 21 {
		t.Fatal("shared pointer")
	}
	bad := p
	bad.Dataset.Scope = "other"
	if _, err = EncodeCheckpoint(bad); err == nil {
		t.Fatal("cross scope")
	}
	if _, err = DecodeCheckpoint([]byte(`{"version":2}`)); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
	if _, err = DecodeCheckpoint(make([]byte, MaxCheckpointBytes+1)); !errors.Is(err, ErrLimit) {
		t.Fatal(err)
	}
	if _, err = DecodeCheckpoint(append(raw, 0)); err == nil {
		t.Fatal("trailing corruption")
	}
}
