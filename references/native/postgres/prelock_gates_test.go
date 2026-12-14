package postgres

import (
	"actionguard.dev/actionguard/catalog"
	"actionguard.dev/actionguard/compiler"
	"actionguard.dev/actionguard/resource"
	"bytes"
	"encoding/hex"
	"encoding/json"
	"math"
	"math/rand"
	"os"
	"reflect"
	"strconv"
	"testing"
	"testing/quick"
)

func TestPrelockGoldenCodec(t *testing.T) {
	raw, e := os.ReadFile("prelocktestdata/gate-vectors.json")
	if e != nil {
		t.Fatal(e)
	}
	var doc struct {
		Vectors []struct {
			Name     string
			Physical struct {
				Database, Catalog, Storage, Tenant string
				Tuple                              string `json:"tuple_hex"`
			}
			Expected string `json:"signed_gate_id"`
		}
	}
	if e = json.Unmarshal(raw, &doc); e != nil {
		t.Fatal(e)
	}
	for _, v := range doc.Vectors {
		key, e := hex.DecodeString(v.Physical.Tuple)
		if e != nil {
			t.Fatal(e)
		}
		got := gateID(v.Physical.Database, v.Physical.Catalog, v.Physical.Storage, v.Physical.Tenant, key)
		if strconv.FormatInt(got, 10) != v.Expected {
			t.Fatalf("%s: %d != %s", v.Name, got, v.Expected)
		}
	}
	if len(doc.Vectors) != 5 {
		t.Fatal("incomplete vectors")
	}
}
func TestPrelockCollisionAndSignedOrdering(t *testing.T) {
	input := []int64{1, math.MinInt64, 0, -1, math.MaxInt64, -1}
	saved := append([]int64{}, input...)
	expected := []int64{math.MinInt64, -1, 0, 1, math.MaxInt64}
	if !reflect.DeepEqual(sortedGateIDs(input), expected) || !reflect.DeepEqual(input, saved) {
		t.Fatal("signed order, collision dedup or caller alias")
	}
	check := func(input []int64) bool {
		out := sortedGateIDs(input)
		for i, x := range out {
			if i > 0 && out[i-1] >= x {
				return false
			}
		}
		for _, v := range input {
			found := false
			for _, x := range out {
				if x == v {
					found = true
				}
			}
			if !found {
				return false
			}
		}
		return reflect.DeepEqual(out, sortedGateIDs(out))
	}
	if e := quick.Check(check, &quick.Config{MaxCount: 2000, Rand: rand.New(rand.NewSource(20261211))}); e != nil {
		t.Fatal(e)
	}
}
func gateFixture() (Token, catalog.Definition, *compiler.Binding) {
	iv, _ := resource.NewInterval("2026-12-09T12:00:00Z", "2026-12-09T13:00:00Z")
	return Token{DatabaseIdentity: "db"}, catalog.Definition{Name: "inkwise", ID: "physical", Version: "1", Resources: []catalog.Resource{{Name: "calendar", ID: "calendar", Kind: "reservations", KeyArity: 1}}}, &compiler.Binding{Footprints: []compiler.ResolvedFootprint{{Operation: 0, Identity: resource.Identity{Catalog: "inkwise", CatalogVersion: "1", Resource: "calendar", Tenant: "tenant", Keys: []string{"a"}}, Access: "read", Predicate: "overlap", Interval: &iv}}, Operations: []compiler.ResolvedOperation{{Kind: "read_reservations"}}}
}
func TestPrelockProjectionCoverage(t *testing.T) {
	token, def, b := gateFixture()
	one, e := reservationGates(token, def, b, "tenant")
	if e != nil || len(one) != 1 {
		t.Fatal(one, e)
	}
	// A guard alone covers the gate; a write or disjoint range never partitions it.
	b.Footprints = append(b.Footprints, b.Footprints[0])
	b.Footprints[1].Operation = 1
	b.Footprints[1].Access = "read_write"
	b.Operations = append(b.Operations, compiler.ResolvedOperation{Kind: "reserve_interval"})
	got, e := reservationGates(token, def, b, "tenant")
	if e != nil || !reflect.DeepEqual(one, got) {
		t.Fatal(got, e)
	}
	def.Version = "2"
	token.Epoch = 2
	for i := range b.Footprints {
		b.Footprints[i].Identity.CatalogVersion = "2"
	}
	got, e = reservationGates(token, def, b, "tenant")
	if e != nil || !reflect.DeepEqual(one, got) {
		t.Fatal("epoch partition", got, e)
	}
	b.Footprints[1].Identity.Keys = []string{"b"}
	got, e = reservationGates(token, def, b, "tenant")
	if e != nil || len(got) != 2 {
		t.Fatal("multi-resource omission", got, e)
	}
	def.Resources[0].Kind = "counter"
	for i := range b.Footprints {
		b.Footprints[i].Interval = nil
		b.Footprints[i].Predicate = "point"
		b.Footprints[i].Access = "read_write"
		b.Operations[i].Kind = "add_counter"
	}
	got, e = reservationGates(token, def, b, "tenant")
	if e != nil || len(got) != 0 {
		t.Fatal("counter-only gained advisory dependency", got, e)
	}
}
func TestPrelockUnsupportedFailsClosed(t *testing.T) {
	cases := []func(*Token, *catalog.Definition, *compiler.Binding){
		func(t *Token, d *catalog.Definition, b *compiler.Binding) { t.DatabaseIdentity = "" },
		func(t *Token, d *catalog.Definition, b *compiler.Binding) { d.ID = "" },
		func(t *Token, d *catalog.Definition, b *compiler.Binding) {
			d.Resources = append(d.Resources, d.Resources[0])
		},
		func(t *Token, d *catalog.Definition, b *compiler.Binding) { b.Operations = nil },
		func(t *Token, d *catalog.Definition, b *compiler.Binding) { b.Operations[0].Kind = "arbitrary" },
		func(t *Token, d *catalog.Definition, b *compiler.Binding) { b.Footprints[0].Operation = 1 },
		func(t *Token, d *catalog.Definition, b *compiler.Binding) { b.Footprints[0].Interval = nil },
		func(t *Token, d *catalog.Definition, b *compiler.Binding) { b.Footprints[0].Predicate = "any" },
		func(t *Token, d *catalog.Definition, b *compiler.Binding) { b.Footprints[0].Identity.Tenant = "other" },
		func(t *Token, d *catalog.Definition, b *compiler.Binding) {
			b.Footprints[0].Identity.Resource = "missing"
		},
		func(t *Token, d *catalog.Definition, b *compiler.Binding) { b.Footprints[0].Access = "write" },
		func(t *Token, d *catalog.Definition, b *compiler.Binding) {
			b.Footprints[0].Interval.End = b.Footprints[0].Interval.Start
		},
	}
	for i, f := range cases {
		token, def, b := gateFixture()
		f(&token, &def, b)
		if _, e := reservationGates(token, def, b, "tenant"); e == nil {
			t.Fatalf("case%d accepted", i)
		}
	}
}
func TestPrelockExplanationIsolation(t *testing.T) {
	p := testPlan(t, "appointment")
	before := p.Explain()
	b, e := p.Bind([]byte(`{"artist":"a","start":"2026-12-09T12:00:00Z","end":"2026-12-09T13:00:00Z"}`), "tenant", "id")
	if e != nil {
		t.Fatal(e)
	}
	first, e := ExplainResourcePrelockV1(b)
	if e != nil {
		t.Fatal(e)
	}
	again, _ := ExplainResourcePrelockV1(b)
	if !bytes.Equal(first, again) || !bytes.Equal(before, p.Explain()) {
		t.Fatal("mutation/nondeterminism")
	}
	first[0] = '!'
	last, _ := ExplainResourcePrelockV1(b)
	if !bytes.Equal(last, again) {
		t.Fatal("alias")
	}
}
func FuzzPrelockGateOrdering(f *testing.F) {
	f.Add([]byte{0, 255, 1, 0})
	f.Fuzz(func(t *testing.T, raw []byte) {
		if len(raw) > 4096 {
			return
		}
		ids := []int64{}
		for _, v := range raw {
			ids = append(ids, int64(int8(v)))
		}
		sorted := sortedGateIDs(ids)
		for i := 1; i < len(sorted); i++ {
			if sorted[i-1] >= sorted[i] {
				t.Fatal("order/dedup")
			}
		}
		if !reflect.DeepEqual(sorted, sortedGateIDs(sorted)) {
			t.Fatal("idempotence")
		}
	})
}

func TestPrelockFootprintBound(t *testing.T) {
	token, def, b := gateFixture()
	fp := b.Footprints[0]
	op := b.Operations[0]
	b.Footprints = nil
	b.Operations = nil
	for i := 0; i < 64; i++ {
		f := fp
		f.Operation = i
		b.Footprints = append(b.Footprints, f)
		b.Operations = append(b.Operations, op)
	}
	ids, e := reservationGates(token, def, b, "tenant")
	if e != nil || len(ids) != 1 {
		t.Fatal("maximum supported coverage", e, ids)
	}
	fp.Operation = 64
	b.Footprints = append(b.Footprints, fp)
	b.Operations = append(b.Operations, op)
	if _, e = reservationGates(token, def, b, "tenant"); e == nil {
		t.Fatal("unbounded footprint accepted")
	}
}
func gateCycle(a, b []int64) bool {
	type state struct {
		i, j   int
		ah, bh uint8
	}
	var walk func(state) bool
	seen := map[state]bool{}
	bit := func(id int64) uint8 {
		if id == -1 {
			return 1
		}
		return 2
	}
	walk = func(s state) bool {
		if seen[s] {
			return false
		}
		seen[s] = true
		aw := s.i < len(a) && s.bh&bit(a[s.i]) != 0
		bw := s.j < len(b) && s.ah&bit(b[s.j]) != 0
		if aw && bw {
			return true
		}
		if s.i < len(a) && !aw {
			n := s
			n.ah |= bit(a[s.i])
			n.i++
			if walk(n) {
				return true
			}
		} else if s.i == len(a) && s.ah != 0 {
			n := s
			n.ah = 0
			if walk(n) {
				return true
			}
		}
		if s.j < len(b) && !bw {
			n := s
			n.bh |= bit(b[s.j])
			n.j++
			if walk(n) {
				return true
			}
		} else if s.j == len(b) && s.bh != 0 {
			n := s
			n.bh = 0
			if walk(n) {
				return true
			}
		}
		return false
	}
	return walk(state{})
}
func TestPrelockExhaustiveCollisionOrdering(t *testing.T) {
	checked := 0
	brokenDetected := false
	for mapping := 0; mapping < 16; mapping++ {
		for aset := 1; aset < 16; aset++ {
			for bset := 1; bset < 16; bset++ {
				seq := func(set int) []int64 {
					out := []int64{}
					seen := map[int64]bool{}
					for r := 0; r < 4; r++ {
						if set&(1<<r) != 0 {
							id := int64(-1)
							if mapping&(1<<r) != 0 {
								id = 0
							}
							if !seen[id] {
								out = append(out, id)
								seen[id] = true
							}
						}
					}
					return out
				}
				a, b := seq(aset), seq(bset)
				if gateCycle(sortedGateIDs(a), sortedGateIDs(b)) {
					t.Fatal("actual-ID order cycle", mapping, aset, bset)
				}
				if gateCycle(a, b) {
					brokenDetected = true
				}
				checked++
			}
		}
	}
	if checked != 3600 || !brokenDetected {
		t.Fatal("negative control or enumeration missing", checked, brokenDetected)
	}
}
