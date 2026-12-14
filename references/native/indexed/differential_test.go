//go:build indexedreview

package indexed

import (
	ref "actionguard.dev/actionguard/scheduler"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

func TestPerTransitionDifferential(t *testing.T) {
	type event struct {
		Kind      string
		ID        uint64
		Action    json.RawMessage `json:",omitempty"`
		AddResult string
		State     json.RawMessage
	}
	total := 0
	budgets := []IndexBudget{{}, {Records: 12, KeyBytes: 4096, ProbeWork: 3}, config().IndexBudget}
	for seed := int64(20261211); seed < 20261243; seed++ {
		for bi, budget := range budgets {
			a := ref.NewReviewHarness(3, 8)
			b := NewReviewHarness(3, 8, Indexed, budget)
			random := rand.New(rand.NewSource(seed))
			history := []event{}
			for step := 0; step < 240; step++ {
				ev := event{}
				kind := random.Intn(10)
				id := uint64(random.Intn(step+1) + 1)
				ev.ID = id
				if kind < 4 {
					ev.Kind = "add"
					p := prep(t, fmt.Sprint("k", random.Intn(6)), fmt.Sprint("req", random.Intn(12)), fmt.Sprint("k", random.Intn(6)))
					if kind == 0 {
						lo := random.Intn(4)
						p = indexRangePrep(t, "calendar", fmt.Sprint("req", random.Intn(12)), lo, lo+1+random.Intn(4-lo), 1+int64(random.Intn(2)), "tenant")
					}
					ev.Action = p.action.Canonical()
					ra, rb := a.Add(p.action), b.Add(p.action)
					ev.AddResult = ra
					if ra != rb {
						t.Fatalf("seed=%d budget=%d step=%d add %s/%s", seed, bi, step, ra, rb)
					}
				} else {
					ev.Kind = []string{"scan", "cancel", "context", "claim", "return", "unknown"}[kind-4]
					a.Event(ev.Kind, id)
					b.Event(ev.Kind, id)
				}
				sa, _ := json.Marshal(a.State())
				sb, _ := json.Marshal(b.State())
				ev.State = sa
				history = append(history, ev)
				total++
				if string(sa) != string(sb) {
					raw, _ := json.Marshal(history)
					t.Fatalf("seed=%d budget=%d step=%d\nref=%s\nindex=%s\nhistory=%s", seed, bi, step, sa, sb, raw)
				}
			}
			// Exercise real invoke panic/quarantine and close transitions after arrivals.
			for _, kind := range []string{"claim", "fail", "close", "scan"} {
				a.Event(kind, 1)
				b.Event(kind, 1)
				sa, _ := json.Marshal(a.State())
				sb, _ := json.Marshal(b.State())
				total++
				history = append(history, event{Kind: kind, ID: 1, State: sa})
				if string(sa) != string(sb) {
					t.Fatalf("terminal %s seed %d", kind, seed)
				}
			}
			if dir := os.Getenv("ACTIONGUARD_HISTORY_DIR"); dir != "" {
				if err := os.MkdirAll(dir, 0755); err != nil {
					t.Fatal(err)
				}
				raw, _ := json.MarshalIndent(map[string]any{"seed": seed, "budget": budget, "transitions": history, "reference": a.State(), "indexed": b.State()}, "", "  ")
				if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("differential-%d-%d.json", seed, bi)), raw, 0644); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	t.Logf("compared %d state transitions across 32 seeds x 3 budgets; actual reference Submit/dispatch/cancel/invoke/close", total)
}
func TestControlledQuarantineAndUnknownParity(t *testing.T) {
	for _, terminal := range []string{"fail", "unknown", "return"} {
		a := ref.NewReviewHarness(2, 8)
		b := NewReviewHarness(2, 8, Indexed, config().IndexBudget)
		for _, p := range []*Prepared{prep(t, "x", "first"), prep(t, "x", "older", "y"), prep(t, "y", "younger"), prep(t, "z", "independent")} {
			if a.Add(p.action) != b.Add(p.action) {
				t.Fatal("add")
			}
		}
		for _, ev := range []struct {
			k  string
			id uint64
		}{{"claim", 1}, {terminal, 1}, {"scan", 0}, {"close", 0}} {
			a.Event(ev.k, ev.id)
			b.Event(ev.k, ev.id)
			x, _ := json.Marshal(a.State())
			y, _ := json.Marshal(b.State())
			if string(x) != string(y) {
				t.Fatalf("%s: %s / %s", terminal, x, y)
			}
		}
	}
}

func TestContinuousArrivalsPreserveOlderReservation(t *testing.T) {
	a := ref.NewReviewHarness(2, 8)
	b := NewReviewHarness(2, 8, Indexed, config().IndexBudget)
	compare := func() {
		t.Helper()
		x, _ := json.Marshal(a.State())
		y, _ := json.Marshal(b.State())
		if string(x) != string(y) {
			t.Fatalf("%s / %s", x, y)
		}
	}
	for _, p := range []*Prepared{prep(t, "hot", "first"), prep(t, "hot", "older", "x"), prep(t, "x", "younger")} {
		if a.Add(p.action) != b.Add(p.action) {
			t.Fatal("add")
		}
		compare()
	}
	a.Event("claim", 1)
	b.Event("claim", 1)
	compare()
	for i := 0; i < 64; i++ {
		p := prep(t, fmt.Sprint("independent", i), fmt.Sprint("arrival", i))
		if a.Add(p.action) != b.Add(p.action) {
			t.Fatal("arrival")
		}
		compare()
		id := uint64(i + 4)
		for _, kind := range []string{"claim", "return"} {
			a.Event(kind, id)
			b.Event(kind, id)
			compare()
		}
		st := b.State()
		if len(st.Queue) != 2 || st.Queue[0] != 2 || st.Queue[1] != 3 {
			t.Fatal("reservation bypassed", st)
		}
	}
	a.Event("return", 1)
	b.Event("return", 1)
	compare()
	st := b.State()
	if len(st.Active) != 1 || st.Active[0] != 2 || len(st.Queue) != 1 || st.Queue[0] != 3 {
		t.Fatal("older not selected after release", st)
	}
	a.Event("close", 0)
	b.Event("close", 0)
	compare()
}
