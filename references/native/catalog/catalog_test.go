package catalog

import (
	"bytes"
	"math/rand"
	"os"
	"testing"
	"testing/quick"

	"actionguard.dev/actionguard/compiler"
)

func fixture() Definition {
	return Definition{Name: "inkwise", ID: "inkwise", Version: "1", Resources: []Resource{{Name: "credits", ID: "credits", Kind: "counter", KeyArity: 1, Max: "1000000"}}}
}
func TestDescriptor(t *testing.T) {
	d, e := New(fixture())
	if e != nil {
		t.Fatal(e)
	}
	src, e := os.ReadFile("../examples/valid/counter.json")
	if e != nil {
		t.Fatal(e)
	}
	p, di := compiler.Compile(src)
	if len(di) > 0 {
		t.Fatal(di)
	}
	if e = d.Match(p); e != nil {
		t.Fatal(e)
	}
	b := d.Canonical()
	b[0] = '!'
	a := d.Definition()
	a.Resources[0].Max = "0"
	if d.Definition().Resources[0].Max != "1000000" || d.Canonical()[0] != '{' {
		t.Fatal("descriptor mutated")
	}
	for _, change := range []func(*Definition){func(x *Definition) { x.ID = "x;drop" }, func(x *Definition) { x.Resources = append(x.Resources, x.Resources[0]) }, func(x *Definition) { x.Resources[0].Max = "9223372036854775808" }, func(x *Definition) { x.Resources[0].KeyArity = 0 }, func(x *Definition) { x.Version = "01" }, func(x *Definition) { x.Resources[0].Kind = "sql" }} {
		x := fixture()
		change(&x)
		if _, e := New(x); e == nil {
			t.Fatal("accepted invalid catalog", x)
		}
	}
	x := fixture()
	x.Version = "2"
	next, _ := New(x)
	if e = d.Evolution(next); e != nil {
		t.Fatal(e)
	}
	x.Resources[0].ID = "other"
	next, _ = New(x)
	if e = d.Evolution(next); e == nil {
		t.Fatal("identity replacement accepted")
	}
	x = fixture()
	x.Resources[0].Max = "999"
	bad, _ := New(x)
	if bad.Match(p) == nil {
		t.Fatal("bound mismatch accepted")
	}
}
func TestTupleProperties(t *testing.T) {
	f := func(a, b uint64) bool {
		x := []string{stringID(a), stringID(b)}
		v, e := Tuple(x, 2)
		w, g := Tuple(x, 2)
		return e == nil && g == nil && bytes.Equal(v, w) && ValidTuple(v, 2) && !ValidTuple(append(v, 0), 2) && !ValidTuple(v, 1)
	}
	if e := quick.Check(f, &quick.Config{MaxCount: 10000, Rand: rand.New(rand.NewSource(20261209))}); e != nil {
		t.Fatal(e)
	}
	a, _ := Tuple([]string{"ab", "c"}, 2)
	b, _ := Tuple([]string{"a", "bc"}, 2)
	if bytes.Equal(a, b) {
		t.Fatal("boundary collision")
	}
}
func stringID(v uint64) string {
	const alphabet = "0123456789abcdef"
	b := make([]byte, 16)
	for i := range b {
		b[i] = alphabet[v&15]
		v >>= 4
	}
	return string(b)
}
func FuzzTuple(f *testing.F) {
	f.Add([]byte{0, 0, 0, 1}, 1)
	f.Fuzz(func(t *testing.T, b []byte, n int) {
		if ValidTuple(b, n) {
			if n < 1 || n > 4 {
				t.Fatal("bad arity accepted")
			}
		}
	})
}
