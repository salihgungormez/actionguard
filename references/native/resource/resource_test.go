package resource

import (
	"fmt"
	"math/rand"
	"testing"
	"testing/quick"
)

func TestTupleIdentity(t *testing.T) {
	a := Identity{"inkwise", "1", "calendar", "t", []string{"a:b", "c"}}
	b := a
	b.Keys = []string{"a", "b:c"}
	x, e := a.Encode()
	if e != nil {
		t.Fatal(e)
	}
	y, e := b.Encode()
	if e != nil || x == y {
		t.Fatal("tuple boundary collision")
	}
	a.Tenant = ""
	if _, e = a.Encode(); e == nil {
		t.Fatal("empty tenant accepted")
	}
	property := func(x, y uint64) bool {
		a := Identity{"inkwise", "1", "calendar", "t", []string{fmt.Sprint(x)}}
		b := a
		b.Keys = []string{fmt.Sprint(y)}
		p, e := a.Encode()
		q, f := b.Encode()
		return e == nil && f == nil && ((p == q) == (x == y))
	}
	if e := quick.Check(property, &quick.Config{MaxCount: 1000, Rand: rand.New(rand.NewSource(3))}); e != nil {
		t.Fatal(e)
	}
}
func TestHalfOpenRanges(t *testing.T) {
	if _, e := NewInterval("2026-01-01T00:00:00Z", "2026-01-01T00:00:00Z"); e == nil {
		t.Fatal("empty range")
	}
	a, e := NewInterval("2026-01-01T01:00:00+01:00", "2026-01-01T00:00:00.000001Z")
	if e != nil || a.Start != "2026-01-01T00:00:00Z" {
		t.Fatal(a, e)
	}
}
func FuzzIdentity(f *testing.F) {
	f.Add("a:b", "c", "a", "b:c")
	f.Fuzz(func(t *testing.T, a, b, c, d string) {
		x := Identity{"inkwise", "1", "calendar", "t", []string{a, b}}
		y := x
		y.Keys = []string{c, d}
		p, e := x.Encode()
		q, g := y.Encode()
		if e == nil && g == nil && p == q && (a != c || b != d) {
			t.Fatal("identity collision")
		}
	})
}
