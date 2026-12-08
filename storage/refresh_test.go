package storage

import (
	"reflect"
	"testing"
	"time"
)

func TestRefreshRangesSeparateFromCoverage(t *testing.T) {
	now := time.UnixMilli(10000)
	want := Interval{10, 100}
	ranges := []CoverageRange{evidence(10, 20, CoverageVerified), evidence(20, 40, CoverageUnknown), evidence(40, 50, CoverageGap), evidence(50, 60, CoverageUnknown), evidence(60, 70, CoverageUnknown), evidence(70, 80, CoverageUnknown), evidence(80, 90, CoverageUnknown)}
	ranges[1].FetchedAt = 9999  // recent
	ranges[2].FetchedAt = 9999  // gap remains a gap
	ranges[3].FetchedAt = 9000  // exactly expired
	ranges[4].FetchedAt = 10001 // clock moved backwards
	ranges[5].FetchedAt = 0     // migrated or empty
	ranges[6].FetchedAt = 89    // page not elapsed when received
	got, err := RefreshRanges(want, ranges, now, time.Second)
	if err != nil || !reflect.DeepEqual(got, []Interval{{40, 100}}) {
		t.Fatalf("%v %v", got, err)
	}
	strict, err := MissingRanges(want, ranges)
	if err != nil || !reflect.DeepEqual(strict, []Interval{{20, 100}}) {
		t.Fatalf("%v %v", strict, err)
	}
	got, err = RefreshRanges(want, ranges, now, 0)
	if err != nil || !reflect.DeepEqual(got, strict) {
		t.Fatalf("%v %v", got, err)
	}
}
