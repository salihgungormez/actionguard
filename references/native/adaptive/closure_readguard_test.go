//go:build postgres

package adaptive

import (
	"actionguard.dev/actionguard/compiler"
	"actionguard.dev/actionguard/contract"
	"actionguard.dev/actionguard/expr"
	"actionguard.dev/actionguard/postgres"
	"encoding/json"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
)

// Exact original canonical read_reservations + reserve_interval contract,
// including unused bound inputs. Only wrapper policy selection differs.
func originalReadguardPlan(t *testing.T, h *pgFixture) (*postgres.Plan, *compiler.Program) {
	raw := originalReadguardSource(t)
	h.source = raw
	p, err := h.owner.Register(h.ctx, raw)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := h.run.Compile(h.ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	return plan, p
}
func originalReadguardInput(delta string) []byte {
	b, _ := json.Marshal(map[string]string{"account": "a", "delta": delta, "start": "2026-12-09T12:00:00Z", "end": "2026-12-09T13:00:00Z", "unused": "unused"})
	return b
}
func TestAdaptiveClosureReadguard(t *testing.T) {
	for _, a := range []postgres.AdmissionProtocol{postgres.AdmissionV1, postgres.AdmissionV2} {
		for _, policy := range []Policy{SerialDirect, Pairwise, Indexed} {
			for _, seed := range []int64{20261209, 1} {
				t.Run(fmt.Sprintf("%s/%s/seed_%d", a, policy, seed), func(t *testing.T) {
					h := pgHarness(t)
					plan, p := originalReadguardPlan(t, h)
					if err := h.owner.SeedCounter(h.ctx, "credits", "tenant", []string{"a"}, 8); err != nil {
						t.Fatal(err)
					}
					c := testConfig()
					c.Admission = a
					c.Policy = policy
					c.Workers = 4
					e := nativeEngine(t, h, c)
					rng := rand.New(rand.NewSource(seed))
					ps := make([]*Prepared, 16)
					type record struct {
						ID                     string
						Input                  json.RawMessage
						Invocation, Completion uint64
						Outcome                Outcome
						Error                  string
					}
					history := make([]record, 16)
					for i := range ps {
						delta := "1"
						if rng.Intn(2) == 0 {
							delta = "-1"
						}
						input := originalReadguardInput(delta)
						id := fmt.Sprint("intent_", i)
						var err error
						ps[i], err = Prepare(plan, p, input, "tenant", id)
						if err != nil {
							t.Fatal(err)
						}
						history[i].ID = id
						history[i].Input = input
					}
					var clock atomic.Uint64
					var ready, done sync.WaitGroup
					ready.Add(16)
					done.Add(16)
					start := make(chan struct{})
					for i := range history {
						go func(i int) {
							defer done.Done()
							ready.Done()
							<-start
							history[i].Invocation = clock.Add(1)
							handle, err := e.Submit(h.ctx, ps[i])
							if err == nil {
								history[i].Outcome, err = handle.Wait(h.ctx)
							}
							history[i].Completion = clock.Add(1)
							if err != nil {
								history[i].Error = err.Error()
							}
						}(i)
					}
					ready.Wait()
					close(start)
					done.Wait()
					defer func() {
						evidence(t, map[string]any{"seed": seed, "config": c, "history": history, "contract_digest": p.Hash(), "snapshot": e.Snapshot(), "rows": captureRows(t, h), "failed": t.Failed()})
					}()
					commits, rejected := 0, 0
					for i, r := range history {
						if r.Error != "" || r.Outcome.Result == nil {
							t.Fatal(r)
						}
						o := r.Outcome.Result
						if o.AdmissionAttempts < 1 || o.AdmissionAttempts > 20 || o.BusinessAttempts < 1 || o.BusinessAttempts > 20 {
							t.Fatal("retry budget", r)
						}
						switch o.Status {
						case postgres.Committed:
							commits++
							assertReceipt(t, h, ps[i], "tenant", r.ID, "committed")
						case postgres.Rejected:
							if o.SQLState != "23P01" || o.Code != "reservation_conflict" {
								t.Fatal(o)
							}
							rejected++
							assertReceipt(t, h, ps[i], "tenant", r.ID, "accepted")
						default:
							t.Fatal("strict original progress", r)
						}
					}
					if commits != 1 || rejected != 15 || h.value(t, "tenant", "a") != 8 {
						t.Fatal("strict outcome accounting", commits, rejected)
					}
					assertRows(t, h, 1, 1, 15)
				})
			}
		}
	}
}

func originalReadguardSource(t testing.TB) []byte {
	t.Helper()
	key := expr.Source{Op: "param", Name: ptr("account")}
	start := expr.Source{Op: "param", Name: ptr("start")}
	end := expr.Source{Op: "param", Name: ptr("end")}
	read := contract.Operation{Kind: "read_reservations", Resource: "calendar", Keys: []expr.Source{key}, Start: &start, End: &end}
	reserve := read
	reserve.Kind = "reserve_interval"
	src := contract.Source{Language: contract.Language, Name: "campaign", Version: "1", Catalog: "inkwise", CatalogVersion: "1", Parameters: []contract.Parameter{{Name: "account", Type: expr.ID}, {Name: "delta", Type: expr.Int}, {Name: "start", Type: expr.Instant}, {Name: "end", Type: expr.Instant}, {Name: "unused", Type: expr.ID}}, Resources: []contract.Resource{{Name: "calendar", Kind: "reservations", KeyArity: 1}}, Invariants: []contract.Invariant{{Kind: "non_overlapping", Resource: "calendar"}}, Preconditions: []expr.Source{}, Operations: []contract.Operation{read, reserve}}
	raw, err := json.Marshal(src)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestAdaptiveClosureSourceMetadata(t *testing.T) {
	p, di := compiler.Compile(originalReadguardSource(t))
	if len(di) > 0 {
		t.Fatal(di)
	}
	if p.Hash() != "sha256:78562148140ca809474f941c0570bd237ca369295ef8bc9fc1a4fcd90671dae8" {
		t.Fatal("canonical original read-guard contract drift", p.Hash())
	}
}
