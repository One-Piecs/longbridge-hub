package storage

import (
	"reflect"
	"testing"
)

func evidence(start, end int64, status CoverageStatus) CoverageRange {
	return CoverageRange{Interval: Interval{start, end}, Status: status, Evidence: "synthetic fixture"}
}

func TestMissingRanges(t *testing.T) {
	cases := []struct {
		name   string
		ranges []CoverageRange
		want   []Interval
	}{
		{"empty", nil, []Interval{{10, 100}}},
		{"outside", []CoverageRange{evidence(0, 10, CoverageVerified), evidence(100, 120, CoverageVerified)}, []Interval{{10, 100}}},
		{"clipped adjacent", []CoverageRange{evidence(50, 120, CoverageVerified), evidence(0, 50, CoverageVerified)}, []Interval{}},
		{"partial", []CoverageRange{evidence(70, 90, CoverageVerified), evidence(20, 30, CoverageVerified)}, []Interval{{10, 20}, {30, 70}, {90, 100}}},
		{"negative evidence", []CoverageRange{evidence(10, 20, CoverageVerified), evidence(20, 40, CoverageGap), evidence(40, 100, CoverageUnknown)}, []Interval{{20, 100}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := MissingRanges(Interval{10, 100}, tc.ranges)
			if err != nil || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %v, %v; want %v", got, err, tc.want)
			}
		})
	}
}

func TestMissingRangesRejectsInvalidEvidence(t *testing.T) {
	cases := [][]CoverageRange{
		{evidence(1, 20, CoverageVerified), evidence(19, 30, CoverageGap)},
		{evidence(20, 20, CoverageVerified)},
		{evidence(10, 20, "unrecognized")},
		{{Interval: Interval{10, 20}, Status: CoverageVerified}},
	}
	for _, ranges := range cases {
		if _, err := MissingRanges(Interval{10, 100}, ranges); err == nil {
			t.Fatalf("accepted invalid evidence: %+v", ranges)
		}
	}
	if _, err := MissingRanges(Interval{10, 10}, nil); err == nil {
		t.Fatal("accepted empty request")
	}
}
