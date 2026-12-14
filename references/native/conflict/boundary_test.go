package conflict

import (
	"bytes"
	"math"
	"testing"

	"actionguard.dev/actionguard/contract"
)

func TestNormalizationAndNumericExtremes(t *testing.T) {
	v := fixture(t, "reservations", reservation("reserve_interval"))
	a, err := v.Bind([]byte(`{"key":"artist","write":"w","delta":"1","start":"2026-12-09T12:00:00Z","end":"2026-12-09T12:01:00Z"}`), "tenant", "request")
	if err != nil {
		t.Fatal(err)
	}
	b, err := v.Bind([]byte(`{"end":"2026-12-09T15:01:00.000000+03:00","delta":"1","write":"w","key":"artist","start":"2026-12-09T15:00:00+03:00"}`), "tenant", "request")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(a.Canonical(), b.Canonical()) || a.Hash() != b.Hash() {
		t.Fatal("equivalent normalized bindings changed identity")
	}
	for _, delta := range []int64{math.MaxInt64, math.MinInt64} {
		ops := make([]contract.Operation, 64)
		for i := range ops {
			ops[i] = counter(delta)
		}
		c := fixture(t, "counter", ops...)
		left, right := bound(t, c, "same", "left", 0, 1), bound(t, c, "same", "right", 0, 1)
		if r := Classify(left, right); r.Class != Coordination {
			t.Fatal("overflow created a false protected window", delta, r)
		}
	}
	// Invalid and finite-domain-exceeding public spans must never prove separation.
	for _, s := range []Span{{0, 0}, {2, 1}, {math.MinInt64, 0}, {0, math.MaxInt64}} {
		valid := Span{10, 20}
		if RangeRelation(&s, &valid) != RangeUnknown || !s.Overlaps(valid) {
			t.Fatal("invalid span declared separate", s)
		}
	}
}
