//go:build postgres

package indexed

import (
	"actionguard.dev/actionguard/compiler"
	"actionguard.dev/actionguard/contract"
	"actionguard.dev/actionguard/expr"
	"actionguard.dev/actionguard/postgres"
	ref "actionguard.dev/actionguard/scheduler"
	"encoding/json"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func compositionPlan(t *testing.T, h *pgFixture) (*postgres.Plan, *compiler.Program) {
	key := expr.Source{Op: "param", Name: ptr("account")}
	start, end := expr.Source{Op: "param", Name: ptr("start")}, expr.Source{Op: "param", Name: ptr("end")}
	read := contract.Operation{Kind: "read_reservations", Resource: "calendar", Keys: []expr.Source{key}, Start: &start, End: &end}
	reserve := read
	reserve.Kind = "reserve_interval"
	src := contract.Source{Language: contract.Language, Name: "campaign", Version: "1", Catalog: "inkwise", CatalogVersion: "1", Parameters: []contract.Parameter{{Name: "account", Type: expr.ID}, {Name: "delta", Type: expr.Int}, {Name: "start", Type: expr.Instant}, {Name: "end", Type: expr.Instant}, {Name: "unused", Type: expr.ID}}, Resources: []contract.Resource{{Name: "calendar", Kind: "reservations", KeyArity: 1}}, Invariants: []contract.Invariant{{Kind: "non_overlapping", Resource: "calendar"}}, Preconditions: []expr.Source{}, Operations: []contract.Operation{read, reserve}}
	raw, e := json.Marshal(src)
	if e != nil {
		t.Fatal(e)
	}
	h.source = raw
	program, e := h.owner.Register(h.ctx, raw)
	if e != nil {
		t.Fatal(e)
	}
	plan, e := h.run.Compile(h.ctx, program)
	if e != nil {
		t.Fatal(e)
	}
	return plan, program
}
func compositionInput(delta string) []byte {
	b, _ := json.Marshal(map[string]string{"account": "a", "delta": delta, "start": "2026-12-09T12:00:00Z", "end": "2026-12-09T13:00:00Z", "unused": "unused"})
	return b
}
func TestCompositionProgress(t *testing.T) {
	for _, a := range []Protocol{V1, V2} {
		for _, policy := range []string{"direct", "pairwise", "indexed"} {
			for _, seed := range []int64{20261209, 1} {
				t.Run(fmt.Sprintf("%s/%s/seed_%d", a, policy, seed), func(t *testing.T) { compositionProgress(t, a, policy, seed) })
			}
		}
	}
}
func compositionProgress(t *testing.T, a Protocol, policy string, seed int64) {
	h := pgHarness(t)
	plan, program := compositionPlan(t, h)
	if e := h.owner.SeedCounter(h.ctx, "credits", "tenant", []string{"a"}, 8); e != nil {
		t.Fatal(e)
	}
	c := config()
	c.Protocol = a
	c.Strategy = Indexed
	c.Workers = 4
	c.MaxQueued = 32
	c.Policy = postgres.RetryPolicy{MaxAttempts: 20, Backoff: time.Millisecond}
	var is *Scheduler
	var ps *ref.Scheduler
	var e error
	if policy == "indexed" {
		is, e = NewWithExecutor(h.run, c, postgres.PrelockV1Locking)
	}
	if policy == "pairwise" {
		ps, e = ref.NewWithExecutor(h.run, ref.Config{Workers: c.Workers, MaxQueued: c.MaxQueued, MaxChargedBytes: c.MaxChargedBytes, MaxFootprints: c.MaxFootprints, Protocol: ref.Protocol(a), Policy: c.Policy}, postgres.PrelockV1Locking)
	}
	if e != nil {
		t.Fatal(e)
	}
	if is != nil {
		defer shutdown(t, is)
	}
	if ps != nil {
		defer func() {
			if e := ps.Shutdown(h.ctx); e != nil {
				t.Error(e)
			}
		}()
	}
	const n = 16
	rng := rand.New(rand.NewSource(seed))
	prepared := make([]*Prepared, n)
	pp := make([]*ref.Prepared, n)
	inputs := make([]json.RawMessage, n)
	for i := range prepared {
		delta := "1"
		if rng.Intn(2) == 0 {
			delta = "-1"
		}
		inputs[i] = compositionInput(delta)
		key := fmt.Sprint("intent_", i)
		prepared[i], e = Prepare(plan, program, inputs[i], "tenant", key)
		if e != nil {
			t.Fatal(e)
		}
		if ps != nil {
			pp[i], e = ref.Prepare(plan, program, inputs[i], "tenant", key)
			if e != nil {
				t.Fatal(e)
			}
		}
	}
	type record struct {
		ID                     string          `json:"id"`
		Input                  json.RawMessage `json:"input"`
		Invocation, Completion uint64
		Outcome                Outcome
		Error                  string
	}
	history := make([]record, n)
	var clock atomic.Uint64
	var ready, done sync.WaitGroup
	start := make(chan struct{})
	ready.Add(n)
	done.Add(n)
	for i := range history {
		go func(i int) {
			defer done.Done()
			ready.Done()
			<-start
			history[i].ID = fmt.Sprint("intent_", i)
			history[i].Input = inputs[i]
			history[i].Invocation = clock.Add(1)
			var err error
			switch policy {
			case "direct":
				var r postgres.Result
				r, err = DirectWithExecutor(h.ctx, h.run, prepared[i], a, postgres.PrelockV1Locking, c.Policy)
				history[i].Outcome = Outcome{Local: "returned", Result: &r}
			case "pairwise":
				var handle *ref.Handle
				handle, err = ps.Submit(h.ctx, pp[i])
				if err == nil {
					var o ref.Outcome
					o, err = handle.Wait(h.ctx)
					history[i].Outcome = Outcome{Local: o.Local, Result: o.Result, QueueNS: o.QueueNS, ExecutionNS: o.ExecutionNS}
				}
			case "indexed":
				var handle *Handle
				handle, err = is.Submit(h.ctx, prepared[i])
				if err == nil {
					history[i].Outcome, err = handle.Wait(h.ctx)
				}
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
		evidence(t, map[string]any{"admission": a, "locking": postgres.PrelockV1Locking, "policy": policy, "seed": seed, "clients": n, "history": history, "rows": captureRows(t, h), "test_failed": t.Failed()})
	}()
	commits, rejected := 0, 0
	for i, r := range history {
		if r.Error != "" || r.Outcome.Result == nil {
			t.Fatal(r)
		}
		o := r.Outcome.Result
		if o.AdmissionAttempts < 1 || o.AdmissionAttempts > 20 || o.BusinessAttempts < 1 || o.BusinessAttempts > 20 {
			t.Fatal("retry bound", r)
		}
		switch o.Status {
		case postgres.Committed:
			commits++
		case postgres.Rejected:
			if o.SQLState != "23P01" || o.Code != "reservation_conflict" {
				t.Fatal(o)
			}
			rejected++
		default:
			t.Fatal("strict healthy outcome", r)
		}
		var st, fp string
		if e := h.sql.QueryRowContext(h.ctx, "SELECT status,fingerprint FROM "+h.tab("requests")+" WHERE tenant_id='tenant' AND request_key=$1", r.ID).Scan(&st, &fp); e != nil {
			t.Fatal(e)
		}
		want := "accepted"
		if o.Status == postgres.Committed {
			want = "committed"
		}
		if st != want || fp != prepared[i].bound.Fingerprint() {
			t.Fatal("receipt mismatch", r)
		}
	}
	if commits != 1 || rejected != 15 || h.value(t, "tenant", "a") != 8 {
		t.Fatal("strict accounting", commits, rejected)
	}
	var count, bad int
	if e := h.sql.QueryRowContext(h.ctx, "SELECT count(*) FROM "+h.tab("r_calendar")).Scan(&count); e != nil || count != 1 {
		t.Fatal(count, e)
	}
	if e := h.sql.QueryRowContext(h.ctx, "SELECT count(*) FROM "+h.tab("r_calendar")+" a JOIN "+h.tab("r_calendar")+" b ON a.ctid<b.ctid AND a.tenant_id=b.tenant_id AND a.key_tuple=b.key_tuple AND a.during && b.during").Scan(&bad); e != nil || bad != 0 {
		t.Fatal(bad, e)
	}
	if is != nil {
		if e := is.Shutdown(h.ctx); e != nil {
			t.Fatal(e)
		}
		t.Logf("index stats %+v", is.IndexStats())
	}
	if ps != nil {
		if e := ps.Shutdown(h.ctx); e != nil {
			t.Fatal(e)
		}
	}
}
