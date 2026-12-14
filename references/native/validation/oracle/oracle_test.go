package oracle

import (
	"math"
	"testing"
)

func initial() (State, Key) {
	k := Key{"credits", "tenant", []string{"a"}}
	return State{map[string]int64{"credits": 10}, map[string]int64{k.String(): 1}, []Range{}}, k
}
func TestIndependentTransitions(t *testing.T) {
	s, k := initial()
	a := Action{"a", []Op{{Kind: "add_counter", Key: k, Delta: -1}, {Kind: "add_counter", Key: k, Delta: -1}}}
	n, ok, _ := Apply(s, a)
	if ok || !Equivalent(n, s) {
		t.Fatal("partial prefix")
	}
	s.Bounds["credits"] = math.MaxInt64
	s.Counters[k.String()] = math.MaxInt64
	if _, ok, _ = Apply(s, Action{"overflow", []Op{{Kind: "add_counter", Key: k, Delta: 1}}}); ok {
		t.Fatal("overflow")
	}
	s, k = initial()
	a = Action{"range", []Op{{Kind: "reserve_interval", Key: k, Start: 1, End: 2}, {Kind: "reserve_interval", Key: k, Start: 2, End: 3}}}
	n, ok, _ = Apply(s, a)
	if !ok || Invariants(n).Status != "PASS" {
		t.Fatal("adjacency")
	}
	if _, ok, _ = Apply(n, Action{"overlap", []Op{{Kind: "reserve_interval", Key: k, Start: 1, End: 3}}}); ok {
		t.Fatal("overlap accepted")
	}
}
func TestHistoryDistinctions(t *testing.T) {
	s, k := initial()
	a := Action{"a", []Op{{Kind: "add_counter", Key: k, Delta: 1}}}
	n, _, _ := Apply(s, a)
	r := Record{CallID: "a", Action: a, Invocation: 1, Completion: 2, Status: "committed", Receipt: "committed"}
	if Reconcile(s, n, []Record{r}).Status != "PASS" || Search(s, n, []Record{r}, true, 100).Status != "PASS" {
		t.Fatal("valid history")
	}
	n.Counters[k.String()] = 3
	if Reconcile(s, n, []Record{r}).Property != "AtomicEffects" {
		t.Fatal("double effect undetected")
	}
	r.Status = "unknown"
	r.Receipt = "accepted"
	if Search(s, s, []Record{r}, true, 100).Status != "PASS" {
		t.Fatal("unknown abort")
	}
	if Search(s, n, []Record{r}, true, 0).Status != "BLOCKED" {
		t.Fatal("budget falsely passed")
	}
}
func TestNegativeControls(t *testing.T) {
	s, k := initial()
	bad := clone(s)
	bad.Counters[k.String()] = 11
	if Invariants(bad).Property != "CounterBounds" {
		t.Fatal("bound control")
	}
	bad = clone(s)
	bad.Reservations = []Range{{k, "one", 0, 2}, {k, "two", 1, 3}}
	if Invariants(bad).Property != "NoOverlap" {
		t.Fatal("range control")
	}
	a := Action{"a", []Op{{Kind: "add_counter", Key: k, Delta: -1}, {Kind: "reserve_interval", Key: k, Start: 0, End: 2}}}
	bad = clone(s)
	bad.Counters[k.String()] = 0
	r := Record{CallID: "a", Action: a, Invocation: 1, Completion: 2, Status: "committed", Receipt: "committed"}
	if Reconcile(s, bad, []Record{r}).Property != "AtomicEffects" {
		t.Fatal("partial control")
	}
}
func TestMinimization(t *testing.T) {
	in := []Record{{CallID: "noise"}, {CallID: "bad"}, {CallID: "noise2"}}
	out := Minimize(in, func(rs []Record) bool {
		for _, r := range rs {
			if r.CallID == "bad" {
				return true
			}
		}
		return false
	})
	if len(out) != 1 || out[0].CallID != "bad" {
		t.Fatal(out)
	}
}

func TestCatalogFreshness(t *testing.T) {
	if FreshCatalog(1, 1).Status != "PASS" || FreshCatalog(1, 2).Status != "FAIL" {
		t.Fatal("catalog control")
	}
}

func TestSerializationIsNotLinearizability(t *testing.T) {
	s, k := initial()
	debit := func(id string) Action { return Action{id, []Op{{Kind: "add_counter", Key: k, Delta: -1}}} }
	final, _, _ := Apply(s, debit("b"))
	h := []Record{{CallID: "a", Action: debit("a"), Invocation: 1, Completion: 2, Status: "rejected", Code: "counter_bounds"}, {CallID: "b", Action: debit("b"), Invocation: 3, Completion: 4, Status: "committed", Receipt: "committed"}}
	if Search(s, final, h, false, 100).Status != "PASS" || Search(s, final, h, true, 100).Status != "FAIL" {
		t.Fatal("real-time edges were ignored")
	}
}
func FuzzAtomicRollback(f *testing.F) {
	f.Add(uint64(8), int64(-1), int64(-9))
	f.Add(uint64(0), int64(math.MaxInt64), int64(1))
	f.Fuzz(func(t *testing.T, initialValue uint64, a, b int64) {
		s, k := initial()
		s.Bounds["credits"] = math.MaxInt64
		s.Counters[k.String()] = int64(initialValue & math.MaxInt64)
		before := clone(s)
		next, ok, _ := Apply(s, Action{"fuzz", []Op{{Kind: "add_counter", Key: k, Delta: a}, {Kind: "add_counter", Key: k, Delta: b}}})
		if ok {
			if Invariants(next).Status != "PASS" {
				t.Fatal("accepted invalid state")
			}
		} else if !Equivalent(next, before) {
			t.Fatal("rejected prefix leaked")
		}
	})
}
func TestModelCounterexampleMinimization(t *testing.T) {
	s, k := initial()
	target := Action{"bad", []Op{{Kind: "add_counter", Key: k, Delta: -1}, {Kind: "reserve_interval", Key: k, Start: 1, End: 2}}}
	noise := func(id string) Record {
		return Record{CallID: id, Action: Action{id, []Op{{Kind: "add_counter", Key: k, Delta: 0}}}, Invocation: 1, Completion: 2, Status: "committed", Receipt: "committed"}
	}
	bad := Record{CallID: "bad", Action: target, Invocation: 1, Completion: 2, Status: "committed", Receipt: "committed"}
	out := Minimize([]Record{noise("before"), bad, noise("after")}, func(rs []Record) bool {
		broken := clone(s)
		for _, r := range rs {
			for _, o := range r.Action.Ops {
				if o.Kind == "add_counter" {
					broken.Counters[o.Key.String()] += o.Delta
				}
			}
		}
		return Reconcile(s, broken, rs).Status == "FAIL"
	})
	if len(out) != 1 || out[0].CallID != "bad" {
		t.Fatal("counterexample was not minimized", out)
	}
}
