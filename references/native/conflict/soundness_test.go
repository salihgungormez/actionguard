package conflict

import (
	"actionguard.dev/actionguard/contract"
	"actionguard.dev/actionguard/expr"
	"actionguard.dev/actionguard/validation/oracle"
	"encoding/json"
	"fmt"
	"testing"
)

// Source/model operations are generated together BEFORE compilation. The model
// never derives its transitions from classifier footprints or independence labels.
func TestExhaustiveObservablePairs(t *testing.T) {
	k := func(resource, key string) oracle.Key {
		return oracle.Key{Resource: resource, Tenant: "tenant", Parts: []string{key}}
	}
	add := func(key string, d int64) oracle.Op {
		return oracle.Op{Kind: "add_counter", Key: k("credits", key), Delta: d}
	}
	res := func(start, end int64) oracle.Op {
		return oracle.Op{Kind: "reserve_interval", Key: k("calendar", "artist"), Start: 1796817600000000 + start*60000000, End: 1796817600000000 + end*60000000}
	}
	read := res(0, 2)
	read.Kind = "read_reservations"
	cr := oracle.Op{Kind: "read_counter", Key: k("credits", "a")}
	candidates := [][]oracle.Op{{add("a", 1)}, {add("a", -1)}, {add("b", 1)}, {add("b", -1)}, {add("a", -1), add("a", 1)}, {add("a", -1), add("b", 1)}, {res(0, 1)}, {res(1, 2)}, {res(0, 2)}, {add("a", -1), res(0, 1)}, {read, add("b", 1)}, {cr, add("b", -1)}}
	templates := []*Template{}
	for _, ops := range candidates {
		source := []contract.Operation{}
		hasCounter, hasRange := false, false
		for _, op := range ops {
			out := contract.Operation{Kind: op.Kind, Resource: op.Key.Resource, Keys: []expr.Source{literal(expr.ID, op.Key.Parts[0])}}
			if op.Kind == "add_counter" {
				d := literal(expr.Int, fmt.Sprint(op.Delta))
				out.Delta = &d
			}
			if op.Key.Resource == "calendar" {
				hasRange = true
				s := literal(expr.Instant, fmt.Sprintf("2026-12-09T12:%02d:00Z", (op.Start-1796817600000000)/60000000))
				e := literal(expr.Instant, fmt.Sprintf("2026-12-09T12:%02d:00Z", (op.End-1796817600000000)/60000000))
				out.Start = &s
				out.End = &e
			} else {
				hasCounter = true
			}
			source = append(source, out)
		}
		kind := "counter"
		if hasRange {
			kind = "reservations"
		}
		if hasRange && hasCounter {
			kind = "mixed"
		}
		templates = append(templates, fixture(t, kind, source...))
	}
	checked, independent := 0, 0
	for _, x := range []int64{0, 1, 10} {
		for _, y := range []int64{0, 1, 10} {
			for occupied := 0; occupied < 4; occupied++ {
				initial := oracle.State{Bounds: map[string]int64{"credits": 10}, Counters: map[string]int64{k("credits", "a").String(): x, k("credits", "b").String(): y}, Reservations: []oracle.Range{}}
				if occupied > 0 {
					span := res(0, 1)
					if occupied == 2 {
						span = res(1, 2)
					}
					if occupied == 3 {
						span = res(0, 2)
					}
					initial.Reservations = append(initial.Reservations, oracle.Range{Key: span.Key, ID: "existing", Start: span.Start, End: span.End})
				}
				for i, a := range templates {
					for j, b := range templates {
						result := Classify(bound(t, a, "unused", "left", 0, 1), bound(t, b, "unused", "right", 0, 1))
						aa, bb := oracle.Action{ID: "left", Ops: candidates[i]}, oracle.Action{ID: "right", Ops: candidates[j]}
						sa, oa, ra := oracle.Apply(initial, aa)
						ab, ob, rb := oracle.Apply(sa, bb)
						sb, ob2, rb2 := oracle.Apply(initial, bb)
						ba, oa2, ra2 := oracle.Apply(sb, aa)
						if result.Class == Independent {
							independent++
							if !oracle.Equivalent(ab, ba) || oa != oa2 || ob != ob2 || ra != ra2 || rb != rb2 {
								data, _ := json.Marshal(initial)
								t.Fatalf("unsafe independent i=%d j=%d state=%s", i, j, data)
							}
						}
						checked++
					}
				}
			}
		}
	}
	t.Logf("observable pair/state cases=%d independent certificates checked=%d", checked, independent)
}
func TestBindingAndGraphFailures(t *testing.T) {
	v := fixture(t, "reservations", reservation("reserve_interval"))
	if _, err := v.Bind([]byte(`{"key":"a","write":"w","delta":"1","start":"2026-12-09T12:02:00Z","end":"2026-12-09T12:01:00Z"}`), "tenant", "r"); err == nil {
		t.Fatal("reversed interval")
	}
	if _, _, err := BuildGraph([]Labeled{{ID: "a", Action: &Action{}}}, Indexed, Limits{}); err == nil {
		t.Fatal("forged zero action")
	}
	c := fixture(t, "counter", counter(1))
	x := bound(t, c, "a", "req", 0, 1)
	changed := *c
	changed.context.Epoch++
	actions := []Labeled{{"a", x}, {"b", bound(t, &changed, "b", "other", 0, 1)}}
	graphEqual(t, actions)
	g, stats, err := BuildGraph(actions, Indexed, Limits{})
	if err != nil || !stats.Fallback || len(g.Edges()) != 1 || g.Edges()[0].Analysis.Class != Unknown {
		t.Fatal("mixed context omission", stats, err)
	}
	// Defensive graph accessors and deterministic byte serialization.
	original := g.Canonical()
	copy := g.Edges()
	copy[0].Analysis.Reasons[0].Code = "altered"
	if string(original) != string(g.Canonical()) {
		t.Fatal("graph alias")
	}
}

func TestLargeIndependentSet(t *testing.T) {
	v := fixture(t, "counter", counter(1))
	items := make([]Labeled, 10000)
	for i := range items {
		items[i] = Labeled{fmt.Sprint("v", i), bound(t, v, fmt.Sprint("key", i), fmt.Sprint("request", i), 0, 1)}
	}
	graph, stats, err := BuildGraph(items, Indexed, Limits{})
	if err != nil || len(graph.Edges()) != 0 || stats.CandidatePairs != 0 {
		t.Fatal("large sparse set", stats, err)
	}
	t.Logf("large independent vertices=%d candidates=%d edges=%d", stats.Actions, stats.CandidatePairs, stats.Edges)
}
