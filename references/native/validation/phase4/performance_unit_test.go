//go:build postgres && agcalibration

package phase4

import (
	"actionguard.dev/actionguard/validation/oracle"
	"fmt"
	"math/rand"
	"testing"
)

func TestPhase4PerformanceOracle(t *testing.T) {
	k := oracle.Key{Resource: "credits", Tenant: "tenant", Parts: []string{"hot"}}
	initial := oracle.State{Bounds: map[string]int64{"credits": 1000000}, Counters: map[string]int64{k.String(): 500000}, Reservations: []oracle.Range{}}
	calls := []perfCall{{ID: "r0", Operation: phase4Operation{Counter: true, Keys: []string{"hot"}, Delta: 1}, Result: Result{Status: Committed}}, {ID: "r1", Operation: phase4Operation{Counter: true, Keys: []string{"hot"}, Delta: -1}, Result: Result{Status: Exhausted, SQLState: "40001", BusinessAttempts: 20}}}
	final := oracle.State{Bounds: initial.Bounds, Counters: map[string]int64{k.String(): 500001}, Reservations: []oracle.Range{}}
	receipts := map[string]string{"r0": "committed", "r1": "accepted"}
	if e := perfState(initial, final, calls, receipts, true); e != nil {
		t.Fatal(e)
	}
	final.Counters[k.String()] = 500000
	if e := perfState(initial, final, calls, receipts, true); e == nil {
		t.Fatal("broken lost update control accepted")
	}
	final.Counters[k.String()] = 500001
	receipts["r1"] = "committed"
	if e := perfState(initial, final, calls, receipts, true); e == nil {
		t.Fatal("broken receipt control accepted")
	}
}
func TestPhase4PerformanceInputs(t *testing.T) {
	a, b := rand.New(rand.NewSource(417738)), rand.New(rand.NewSource(417738))
	za, zb := rand.NewZipf(a, 1.2, 1, 127), rand.NewZipf(b, 1.2, 1, 127)
	for i := 0; i < 1024; i++ {
		x, y := perfOperation("zipf", i, a, za), perfOperation("zipf", i, b, zb)
		if x.Keys[0] != y.Keys[0] || x.Delta != y.Delta {
			t.Fatal("seed not reproducible")
		}
		left := perfOperation("ranges_adjacent", i, a, za)
		right := perfOperation("ranges_adjacent", i+1, a, za)
		if left.End != right.Start {
			t.Fatal("adjacency")
		}
		group := perfOperation("ranges_overlap", i, a, za)
		if group.Start != perfOperation("ranges_overlap", i/64*64, a, za).Start {
			t.Fatal("overlap group")
		}
	}
}

func FuzzPhase4PerformanceOracle(f *testing.F) {
	f.Add(int64(1), uint8(7))
	f.Add(int64(-1), uint8(64))
	f.Fuzz(func(t *testing.T, delta int64, count uint8) {
		delta = delta % 10
		n := int(count) + 1
		k := oracle.Key{Resource: "credits", Tenant: "tenant", Parts: []string{"hot"}}
		initial := oracle.State{Bounds: map[string]int64{"credits": 1000000}, Counters: map[string]int64{k.String(): 500000}, Reservations: []oracle.Range{}}
		final := oracle.State{Bounds: initial.Bounds, Counters: map[string]int64{k.String(): 500000 + int64(n)*delta}, Reservations: []oracle.Range{}}
		calls := make([]perfCall, n)
		receipts := map[string]string{}
		for i := range calls {
			id := fmt.Sprint("r", i)
			calls[i] = perfCall{ID: id, Operation: phase4Operation{Counter: true, Keys: []string{"hot"}, Delta: delta}, Result: Result{Status: Committed}}
			receipts[id] = "committed"
		}
		if e := perfState(initial, final, calls, receipts, true); e != nil {
			t.Fatal(e)
		}
		final.Counters[k.String()]++
		if e := perfState(initial, final, calls, receipts, true); e == nil {
			t.Fatal("mutated state accepted")
		}
	})
}

func TestPhase4PerformanceRejectionWitness(t *testing.T) {
	initial := oracle.State{Bounds: map[string]int64{}, Counters: map[string]int64{}, Reservations: []oracle.Range{}}
	op := phase4Operation{Range: true, Keys: []string{"hot"}, Start: 1000000, End: 2000000}
	calls := []perfCall{{ID: "r0", Operation: op, Result: Result{Status: Committed}}, {ID: "r1", Operation: op, Result: Result{Status: Rejected, SQLState: "23P01", Code: "reservation_conflict"}}}
	final := oracle.State{Bounds: initial.Bounds, Counters: map[string]int64{}, Reservations: []oracle.Range{{ID: "r0/0", Key: oracle.Key{Resource: "calendar", Tenant: "tenant", Parts: []string{"hot"}}, Start: op.Start, End: op.End}}}
	receipts := map[string]string{"r0": "committed", "r1": "accepted"}
	if e := perfState(initial, final, calls, receipts, true); e != nil {
		t.Fatal(e)
	}
	calls[1].Operation.Start = 2000000
	calls[1].Operation.End = 3000000
	if e := perfState(initial, final, calls, receipts, true); e == nil {
		t.Fatal("adjacency cannot justify rejection")
	}
}
