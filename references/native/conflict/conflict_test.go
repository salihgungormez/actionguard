package conflict

import (
	"actionguard.dev/actionguard/catalog"
	"actionguard.dev/actionguard/compiler"
	"actionguard.dev/actionguard/contract"
	"actionguard.dev/actionguard/expr"
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand"
	"strconv"
	"testing"
	"testing/quick"
)

func literal(t expr.Type, s string) expr.Source {
	return expr.Source{Op: "literal", Type: t, Value: &s}
}
func param(s string) expr.Source { return expr.Source{Op: "param", Name: &s} }
func fixture(t testing.TB, kind string, ops ...contract.Operation) *Template {
	t.Helper()
	r := "credits"
	k := "counter"
	inv := contract.Invariant{Kind: "bounded_counter", Resource: r}
	max := "10"
	inv.Max = &max
	if kind == "reservations" {
		r = "calendar"
		k = kind
		inv = contract.Invariant{Kind: "non_overlapping", Resource: r}
	}
	d, e := catalog.New(catalog.Definition{Name: "inkwise", ID: "test", Version: "1", Resources: []catalog.Resource{{Name: "credits", ID: "credits", Kind: "counter", KeyArity: 1, Max: "10"}, {Name: "calendar", ID: "calendar", Kind: "reservations", KeyArity: 1}}})
	if e != nil {
		t.Fatal(e)
	}
	s := contract.Source{Language: contract.Language, Name: "test", Version: "1", Catalog: "inkwise", CatalogVersion: "1", Parameters: []contract.Parameter{{Name: "key", Type: expr.ID}, {Name: "delta", Type: expr.Int}, {Name: "start", Type: expr.Instant}, {Name: "end", Type: expr.Instant}}, Resources: []contract.Resource{{Name: r, Kind: k, KeyArity: 1}}, Invariants: []contract.Invariant{inv}, Operations: ops}
	if kind == "mixed" {
		s.Resources = []contract.Resource{{Name: "credits", Kind: "counter", KeyArity: 1}, {Name: "calendar", Kind: "reservations", KeyArity: 1}}
		s.Invariants = []contract.Invariant{{Kind: "bounded_counter", Resource: "credits", Max: &max}, {Kind: "non_overlapping", Resource: "calendar"}}
	}
	s.Parameters = append(s.Parameters, contract.Parameter{Name: "write", Type: expr.ID})
	hasMutation := false
	for _, op := range ops {
		if op.Kind == "add_counter" || op.Kind == "reserve_interval" {
			hasMutation = true
		}
	}
	if !hasMutation {
		extra := counter(0)
		extra.Keys = []expr.Source{param("write")}
		s.Operations = append(s.Operations, extra)
		if k == "reservations" {
			s.Resources = append(s.Resources, contract.Resource{Name: "credits", Kind: "counter", KeyArity: 1})
			s.Invariants = append(s.Invariants, contract.Invariant{Kind: "bounded_counter", Resource: "credits", Max: &max})
		}
	}
	raw, _ := json.Marshal(s)
	p, di := compiler.Compile(raw)
	if len(di) > 0 {
		t.Fatal(di)
	}
	view, e := NewTemplate(p, d, Context{"123:456", 1, catalog.Digest("schema", nil)})
	if e != nil {
		t.Fatal(e)
	}
	return view
}
func counter(delta int64) contract.Operation {
	v := literal(expr.Int, strconv.FormatInt(delta, 10))
	return contract.Operation{Kind: "add_counter", Resource: "credits", Keys: []expr.Source{param("key")}, Delta: &v}
}
func reservation(kind string) contract.Operation {
	s, e := param("start"), param("end")
	return contract.Operation{Kind: kind, Resource: "calendar", Keys: []expr.Source{param("key")}, Start: &s, End: &e}
}
func bound(t testing.TB, view *Template, key, request string, start, end int) *Action {
	t.Helper()
	raw, _ := json.Marshal(map[string]string{"key": key, "write": "w_" + request, "delta": "1", "start": fmt.Sprintf("2026-12-09T12:%02d:00Z", start), "end": fmt.Sprintf("2026-12-09T12:%02d:00Z", end)})
	a, e := view.Bind(raw, "tenant", request)
	if e != nil {
		t.Fatal(e)
	}
	return a
}
func TestBoundClassification(t *testing.T) {
	c := fixture(t, "counter", counter(-1))
	a := bound(t, c, "a", "first", 0, 1)
	b := bound(t, c, "b", "second", 0, 1)
	if Classify(a, b).Class != Independent {
		t.Fatal(Classify(a, b))
	}
	same := bound(t, c, "a", "second", 0, 1)
	r := Classify(a, same)
	if r.Class != Conditional {
		t.Fatal(r)
	}
	obligation := r.Obligations[len(r.Obligations)-1]
	if obligation.Lower != "2" || obligation.Upper != "10" || r.CanOmitEdge() {
		t.Fatal(r)
	}
	if Classify(a, bound(t, c, "b", "first", 0, 1)).Class != Coordination {
		t.Fatal("receipt dependency omitted")
	}
	changed := *c
	changed.context.Epoch = 2
	if Classify(a, bound(t, &changed, "a", "third", 0, 1)).Class != Unknown {
		t.Fatal("stale epoch treated as new invariant domain")
	}
	if a.doc.Footprints[0].Key != bound(t, &changed, "a", "third", 0, 1).doc.Footprints[0].Key {
		t.Fatal("generation leaked into physical key")
	}
	if Classify(&Action{}, b).Class != Unknown || Symbolic(&Template{}, c).Class != Unknown {
		t.Fatal("zero witness admitted")
	}
	rr := fixture(t, "counter", contract.Operation{Kind: "read_counter", Resource: "credits", Keys: []expr.Source{param("key")}})
	if Classify(bound(t, rr, "a", "r1", 0, 1), bound(t, rr, "a", "r2", 0, 1)).Class != Independent {
		t.Fatal("read/read")
	}
	if Classify(a, bound(t, rr, "a", "r2", 0, 1)).Class != Coordination {
		t.Fatal("implicit read omitted")
	}
}
func TestIntervalsAndSymbolic(t *testing.T) {
	view := fixture(t, "reservations", reservation("reserve_interval"))
	a := bound(t, view, "a", "one", 0, 2)
	if Classify(a, bound(t, view, "a", "two", 2, 3)).Class != Independent {
		t.Fatal("half-open adjacency")
	}
	if Classify(a, bound(t, view, "a", "two", 1, 3)).Class != Coordination {
		t.Fatal("overlap omitted")
	}
	read := fixture(t, "reservations", reservation("read_reservations"))
	if Classify(a, bound(t, read, "a", "reader", 1, 3)).Class != Coordination {
		t.Fatal("negative predicate omitted")
	}
	if Classify(a, bound(t, read, "a", "reader", 2, 3)).Class != Independent {
		t.Fatal("disjoint predicate")
	}
	if Symbolic(view, view).Class != Unknown {
		t.Fatal("unbound keys assumed distinct")
	}
	x, y := counter(1), counter(1)
	x.Keys = []expr.Source{literal(expr.ID, "a")}
	y.Keys = []expr.Source{literal(expr.ID, "b")}
	if Symbolic(fixture(t, "counter", x), fixture(t, "counter", y)).Class != Conditional {
		t.Fatal("symbolic binding obligations")
	}
	if RangeRelation(nil, &Span{1, 2}) != RangeUnknown || !(Span{2, 1}).Overlaps(Span{3, 4}) {
		t.Fatal("unknown range must fail closed")
	}
	if RangeRelation(&Span{1, 2}, &Span{2, 3}) != RangeAdjacent {
		t.Fatal("boundary relation")
	}
}
func TestImmutabilityAndBinding(t *testing.T) {
	v := fixture(t, "counter", counter(1))
	a := bound(t, v, "a", "one", 0, 1)
	original := a.Canonical()
	copy := a.Canonical()
	copy[0] = '!'
	fps := a.Footprints()
	fps[0].Key.Tenant = "corrupted"
	if !bytes.Equal(original, a.Canonical()) || a.doc.Footprints[0].Key.Tenant != "tenant" {
		t.Fatal("mutable alias")
	}
	for _, input := range []string{`{}`, `{"key":1}`, `{"key":"a","key":"b"}`, `{"key":"a","delta":"9223372036854775808"}`} {
		if _, e := v.Bind([]byte(input), "tenant", "one"); e == nil {
			t.Fatal("invalid input accepted", input)
		}
	}
	if _, e := NewTemplate(&compiler.Program{}, v.descriptor, v.context); e == nil {
		t.Fatal("forged program")
	}
	def := v.descriptor.Definition()
	def.Resources = append(def.Resources, catalog.Resource{Name: "alias", ID: "credits", Kind: "counter", KeyArity: 1, Max: "10"})
	if _, e := catalog.New(def); e == nil {
		t.Fatal("physical alias accepted")
	}
}
func graphEqual(t testing.TB, actions []Labeled) {
	t.Helper()
	r, _, e := BuildGraph(actions, Reference, Limits{})
	if e != nil {
		t.Fatal(e)
	}
	i, _, e := BuildGraph(actions, Indexed, Limits{})
	if e != nil {
		t.Fatal(e)
	}
	if !bytes.Equal(r.Canonical(), i.Canonical()) {
		t.Fatal("differential graph mismatch")
	}
}
func TestGraphDifferential(t *testing.T) {
	rng := rand.New(rand.NewSource(417738))
	c := fixture(t, "counter", counter(-1))
	r := fixture(t, "reservations", reservation("reserve_interval"))
	read := fixture(t, "reservations", reservation("read_reservations"))
	for trial := 0; trial < 80; trial++ {
		actions := []Labeled{}
		for j := 0; j < 24; j++ {
			view := c
			if j%3 == 0 {
				view = r
			} else if j%3 == 1 {
				view = read
			}
			start := rng.Intn(12)
			a := bound(t, view, fmt.Sprint("k", rng.Intn(4)), fmt.Sprint("req", rng.Intn(20)), start, start+1+rng.Intn(4))
			actions = append(actions, Labeled{fmt.Sprint("v", j), a})
		}
		graphEqual(t, actions)
		rng.Shuffle(len(actions), func(i, j int) { actions[i], actions[j] = actions[j], actions[i] })
		graphEqual(t, actions)
	}
	a := bound(t, c, "a", "one", 0, 1)
	items := []Labeled{{"one", a}, {"two", a}, {"three", a}}
	if g, _, e := BuildGraph(items, Indexed, Limits{MaxCandidates: 1}); e == nil || g != nil {
		t.Fatal("partial graph on limit")
	}
	if g, _, e := BuildGraph(items, Reference, Limits{MaxEdges: 1}); e == nil || g != nil {
		t.Fatal("partial edges")
	}
}

// Exhaustive mathematical interpreter: source-order prefix guards and atomic
// rollback. Independent of the classifier's extrema/window implementation.
func applySteps(x, max int, steps []int) (int, bool) {
	v := x
	for _, d := range steps {
		v += d
		if v < 0 || v > max {
			return x, false
		}
	}
	return v, true
}
func sequences() [][]int {
	out := [][]int{}
	for a := -2; a <= 2; a++ {
		out = append(out, []int{a})
		for b := -2; b <= 2; b++ {
			out = append(out, []int{a, b})
		}
	}
	return out
}
func TestExhaustiveCounterWindows(t *testing.T) {
	seq := sequences()
	checked := 0
	for _, a := range seq {
		for _, b := range seq {
			ops := func(s []int) []contract.Operation {
				out := []contract.Operation{}
				for _, d := range s {
					out = append(out, counter(int64(d)))
				}
				return out
			}
			left := bound(t, fixture(t, "counter", ops(a)...), "a", "left", 0, 1)
			right := bound(t, fixture(t, "counter", ops(b)...), "a", "right", 0, 1)
			r := Classify(left, right)
			if r.Class == Independent {
				t.Fatal("shared counter unsafely declared unconditional")
			}
			for x := 0; x <= 10; x++ {
				ax, oa := applySteps(x, 10, a)
				ab, ob := applySteps(ax, 10, b)
				bx, ob2 := applySteps(x, 10, b)
				ba, oa2 := applySteps(bx, 10, a)
				if r.Class == Conditional {
					w := r.Obligations[len(r.Obligations)-1]
					lo, _ := strconv.Atoi(w.Lower)
					hi, _ := strconv.Atoi(w.Upper)
					if x >= lo && x <= hi && (!oa || !ob || !oa2 || !ob2 || ab != ba) {
						t.Fatal("unsound conditional window", a, b, x, r)
					}
				}
				checked++
			}
		}
	}
	t.Logf("exhaustive counter starting states checked=%d", checked)
	// Arithmetic commutativity is insufficient: actor-specific success changes.
	x, okA := applySteps(1, 10, []int{-1})
	_, okB := applySteps(x, 10, []int{-1})
	if !okA || okB {
		t.Fatal("negative control failed")
	}
	// Net-zero does not remove source-prefix obligations.
	v := fixture(t, "counter", counter(-1), counter(1))
	r := Classify(bound(t, v, "a", "a", 0, 1), bound(t, v, "a", "b", 0, 1))
	if r.Obligations[len(r.Obligations)-1].Lower != "1" {
		t.Fatal("prefix ignored")
	}
	// Stale observations cannot discharge a joint-success window.
	_, first := applySteps(1, 10, []int{-1})
	_, second := applySteps(0, 10, []int{-1})
	if !first || second {
		t.Fatal("stale-state control")
	}
}
func TestExhaustiveIntervals(t *testing.T) {
	v := fixture(t, "reservations", reservation("reserve_interval"))
	checked := 0
	for a := 0; a < 5; a++ {
		for ae := a + 1; ae <= 5; ae++ {
			for b := 0; b < 5; b++ {
				for be := b + 1; be <= 5; be++ {
					left, right := bound(t, v, "a", "l", a, ae), bound(t, v, "a", "r", b, be)
					independent := Classify(left, right).Class == Independent
					overlap := a < be && b < ae
					if independent == overlap {
						t.Fatal("range soundness", a, ae, b, be)
					}
					checked++
				}
			}
		}
	}
	t.Logf("exhaustive interval pairs=%d", checked)
}
func TestProperties(t *testing.T) {
	c := fixture(t, "counter", counter(1))
	property := func(x, y uint8) bool {
		a, b := bound(t, c, fmt.Sprint("k", x), "a", 0, 1), bound(t, c, fmt.Sprint("k", y), "b", 0, 1)
		return Classify(a, b).Class == Classify(b, a).Class
	}
	if e := quick.Check(property, &quick.Config{MaxCount: 1000, Rand: rand.New(rand.NewSource(20261209))}); e != nil {
		t.Fatal(e)
	}
}
func FuzzGraphDifferential(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4})
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 32 {
			data = data[:32]
		}
		v := fixture(t, "reservations", reservation("reserve_interval"))
		a := []Labeled{}
		for i, b := range data {
			start := int(b % 20)
			a = append(a, Labeled{fmt.Sprint("v", i), bound(t, v, fmt.Sprint("k", b%4), fmt.Sprint("r", b%3), start, start+1+int(b%5))})
		}
		graphEqual(t, a)
	})
}
func FuzzBindAnalysis(f *testing.F) {
	f.Add([]byte(`{}`))
	f.Add([]byte(`{"key":"a","write":"w","delta":"1","start":"2026-12-09T12:00:00Z","end":"2026-12-09T13:00:00Z"}`))
	f.Fuzz(func(t *testing.T, input []byte) {
		v := fixture(t, "counter", counter(1))
		a, e := v.Bind(input, "tenant", "one")
		if e == nil {
			if a.Hash() == "" || Classify(a, a).Class != Coordination {
				t.Fatal("bad witness")
			}
		}
	})
}
func BenchmarkGraph(b *testing.B) {
	for _, mode := range []string{"sparse", "hot", "interval_sparse", "interval_dense", "mixed"} {
		for _, n := range []int{64, 256, 1024} {
			for _, alg := range []Algorithm{Reference, Indexed} {
				if n == 1024 && (mode == "hot" || mode == "interval_dense") {
					continue
				}
				b.Run(fmt.Sprintf("%s/n%d/%s", mode, n, alg), func(b *testing.B) {
					c := fixture(b, "counter", counter(1))
					r := fixture(b, "reservations", reservation("reserve_interval"))
					actions := []Labeled{}
					for i := 0; i < n; i++ {
						view := c
						key := fmt.Sprint("k", i)
						start := 0
						if mode == "hot" {
							key = "hot"
						}
						if mode == "interval_sparse" {
							view = r
							key = "artist"
							start = i % 50
							key += fmt.Sprint(i / 50)
						}
						if mode == "interval_dense" {
							view = r
							key = "artist"
						}
						if mode == "mixed" && i%2 == 0 {
							view = r
						}
						actions = append(actions, Labeled{fmt.Sprint("v", i), bound(b, view, key, fmt.Sprint("r", i), start, start+1)})
					}
					g, stats, e := BuildGraph(actions, alg, Limits{})
					if e != nil {
						b.Fatal(e)
					}
					_ = g

					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						if _, _, e := BuildGraph(actions, alg, Limits{}); e != nil {
							b.Fatal(e)
						}
					}
					b.ReportMetric(float64(stats.Edges), "edges")
					b.ReportMetric(float64(stats.CandidatePairs), "pairs")
					b.ReportMetric(float64(stats.Edges)/(float64(n)*float64(n-1)/2), "density")
				})
			}
		}
	}
}
func BenchmarkPair(b *testing.B) {
	c := fixture(b, "counter", counter(1))
	a, x := bound(b, c, "a", "one", 0, 1), bound(b, c, "b", "two", 0, 1)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = Classify(a, x)
	}
}
