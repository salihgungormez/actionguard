//go:build postgres

package phase4

import (
	"actionguard.dev/actionguard/admission"
	"actionguard.dev/actionguard/conflict"
	"actionguard.dev/actionguard/contract"
	"actionguard.dev/actionguard/expr"
	"actionguard.dev/actionguard/validation/oracle"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type phase4Operation struct {
	Counter    bool     `json:"counter"`
	Range      bool     `json:"range"`
	Keys       []string `json:"keys"`
	Delta      int64    `json:"delta"`
	Start, End int64
}
type phase4Call struct {
	ID                     string          `json:"id"`
	Operation              phase4Operation `json:"operation"`
	Invocation, Completion time.Time
	QueueNS, ExecuteNS     int64
	Result                 Result `json:"result"`
	AdmissionError         string `json:"admission_error,omitempty"`
}

func phase4Native(ctx context.Context, h *harness, id string, op phase4Operation, iso sql.IsolationLevel) Result {
	for attempt := 1; attempt <= 20; attempt++ {
		r := func() Result {
			tx, e := h.nativePool.BeginTx(ctx, &sql.TxOptions{Isolation: iso})
			if e != nil {
				return errorResult(e, false)
			}
			defer rollback(tx)
			// Native SQL tuning: acquire one transaction-scoped resource lock before
			// inserting overlapping GiST exclusions. Hash collisions only serialize
			// extra resources; native exclusion remains the correctness boundary.
			if op.Range {
				identity, err := json.Marshal([]string{h.schema, "calendar", "tenant", op.Keys[0]})
				if err != nil {
					panic(err)
				}
				if _, err = tx.ExecContext(ctx, "SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended($1,0))", string(identity)); err != nil {
					return errorResult(err, false)
				}
			}
			if op.Counter {
				keys := append([]string(nil), op.Keys...)
				sort.Strings(keys)
				for _, k := range keys {
					var v int64
					e = tx.QueryRowContext(ctx, "SELECT value FROM "+table(h.schema, "credits")+" WHERE tenant_id='tenant' AND key_tuple=$1 FOR UPDATE", oracleKey(k)).Scan(&v)
					if e == sql.ErrNoRows {
						return rejected("counter_missing")
					}
					if e != nil {
						return errorResult(e, false)
					}
				}
				for _, k := range op.Keys {
					var value int64
					e = tx.QueryRowContext(ctx, "UPDATE "+table(h.schema, "credits")+" SET value=(value::numeric+$2::numeric)::bigint WHERE tenant_id='tenant' AND key_tuple=$1 AND value::numeric+$2::numeric BETWEEN 0 AND 1000000 RETURNING value", oracleKey(k), op.Delta).Scan(&value)
					if e == sql.ErrNoRows {
						return rejected("counter_bounds")
					}
					if e != nil {
						return errorResult(e, false)
					}
				}
			}
			if op.Range {
				_, e = tx.ExecContext(ctx, "INSERT INTO "+table(h.schema, "calendar")+"(tenant_id,key_tuple,request_key,operation_index,during) VALUES('tenant',$1,$2,$3,tstzrange($4,$5,'[)'))", oracleKey(op.Keys[0]), id, len(op.Keys)*boolInt(op.Counter), time.UnixMicro(op.Start).UTC(), time.UnixMicro(op.End).UTC())
				if e != nil {
					r := errorResult(e, false)
					if r.SQLState == "23P01" {
						r.Status = Rejected
						r.Code = "reservation_conflict"
					}
					return r
				}
			}
			return finish(ctx, tx, Committed)
		}()
		r.BusinessAttempts = attempt
		if !r.AutomaticRetryEligible {
			return r
		}
		if attempt == 20 {
			r.Status = Exhausted
			r.AutomaticRetryEligible = false
			r.Code = "retry_budget_exhausted"
			return r
		}
		timer := time.NewTimer(time.Duration(attempt) * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return errorResult(ctx.Err(), false)
		case <-timer.C:
		}
	}
	panic("unreachable")
}
func TestPhase4BaselineCampaign(t *testing.T) {
	// Pilot cells are fixed before any comparison results. They establish tooling,
	// not final hypotheses. Extended matrix is a separate preregistered campaign.
	strategies := []string{"A", "B", "C", "D", "E", "F"}
	modes := []string{"counter_hot", "independent", "ranges_adjacent", "ranges_overlap", "mixed", "multi", "zipf"}
	seed := int64(20261209)
	rng := rand.New(rand.NewSource(seed))
	rng.Shuffle(len(strategies), func(i, j int) { strategies[i], strategies[j] = strategies[j], strategies[i] })
	for _, mode := range modes {
		for _, strategy := range strategies {
			t.Run(mode+"/"+strategy, func(t *testing.T) { phase4Cell(t, mode, strategy, seed) })
		}
	}
}
func phase4Cell(t *testing.T, mode, strategy string, seed int64) {
	h := newHarness(t, "1000000")
	const clients = 16
	const count = 128
	const pool = 16
	var ops []contract.Operation
	if mode != "ranges_adjacent" && mode != "ranges_overlap" {
		ops = append(ops, add())
	}
	if mode == "multi" {
		op := add()
		value := "shared"
		op.Keys = []expr.Source{{Op: "literal", Type: expr.ID, Value: &value}}
		ops = append(ops, op)
	}
	if mode == "mixed" || mode == "ranges_adjacent" || mode == "ranges_overlap" {
		ops = append(ops, reserve())
	}
	plan := h.plan("baseline", ops...)
	view, e := conflict.FromPlan(plan, h.programs[plan.Hash()])
	if e != nil {
		t.Fatal(e)
	}
	h.nativePool.SetMaxOpenConns(pool)
	h.nativePool.SetMaxIdleConns(8)
	cfg := admission.Config{Mode: admission.Direct, MaxRunning: 256, MaxQueued: 0}
	switch strategy {
	case "D":
		cfg = admission.Config{Mode: admission.GlobalFIFO, MaxRunning: 1, MaxQueued: 512}
	case "E":
		cfg = admission.Config{Mode: admission.ResourceFIFO, MaxRunning: pool, MaxQueued: 512}
	case "F":
		cfg = admission.Config{Mode: admission.WorkerPool, MaxRunning: pool, MaxQueued: 512}
	}
	gate, e := admission.New(cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer gate.Close()
	calls := make([]phase4Call, count)
	bindings := make([]*Bound, count)
	actions := make([]*conflict.Action, count)
	keys := map[string]bool{}
	rng := rand.New(rand.NewSource(seed))
	zipf := rand.NewZipf(rng, 1.2, 1, 31)
	for i := range calls {
		key := "hot"
		if mode == "independent" {
			key = fmt.Sprint("k", i)
		}
		if mode == "zipf" {
			key = fmt.Sprint("k", zipf.Uint64())
		}
		start := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
		if mode == "ranges_adjacent" {
			start = start.Add(time.Duration(i) * time.Minute)
		}
		end := start.Add(time.Minute)
		id := fmt.Sprint("r", i)
		delta := int64(1)
		if i%2 == 1 {
			delta = -1
		}
		raw := input(key, strconv.FormatInt(delta, 10), start.Format(time.RFC3339Nano), end.Format(time.RFC3339Nano), "")
		bindings[i], e = plan.Bind(raw, "tenant", id)
		if e != nil {
			t.Fatal(e)
		}
		actions[i], e = view.Bind(raw, "tenant", id)
		if e != nil {
			t.Fatal(e)
		}
		op := phase4Operation{Counter: mode != "ranges_adjacent" && mode != "ranges_overlap", Range: mode == "mixed" || mode == "ranges_adjacent" || mode == "ranges_overlap", Keys: []string{key}, Delta: delta, Start: start.UnixMicro(), End: end.UnixMicro()}
		if mode == "multi" {
			op.Keys = append(op.Keys, "shared")
		}
		for _, k := range op.Keys {
			keys[k] = true
		}
		calls[i] = phase4Call{ID: id, Operation: op}
	}
	for key := range keys {
		h.seed(key, 500000)
	}
	initial, _, e := independentSnapshot(h, map[string]int64{"credits": 1000000})
	if e != nil {
		t.Fatal(e)
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	var next atomic.Int64
	started := time.Now()
	for worker := 0; worker < clients; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for {
				i := int(next.Add(1) - 1)
				if i >= count {
					return
				}
				call := &calls[i]
				call.Invocation = time.Now()
				ctx := h.ctx
				if strategy == "B" || strategy == "C" {
					iso := sql.LevelSerializable
					if strategy == "C" {
						iso = sql.LevelReadCommitted
					}
					call.Result = phase4Native(ctx, h, call.ID, call.Operation, iso)
					call.ExecuteNS = time.Since(call.Invocation).Nanoseconds()
				} else if strategy == "A" {
					// The sealed unscheduled baseline pays no Gate or summary cost.
					call.Result = h.runtime.Execute(ctx, bindings[i], RetryPolicy{MaxAttempts: 20, Backoff: time.Millisecond})
					call.ExecuteNS = time.Since(call.Invocation).Nanoseconds()
				} else {
					permit, err := gate.Acquire(ctx, actions[i])
					if err != nil {
						call.AdmissionError = err.Error()
					} else {
						call.QueueNS = permit.QueueWait().Nanoseconds()
						began := time.Now()
						call.Result = h.runtime.Execute(ctx, bindings[i], RetryPolicy{MaxAttempts: 20, Backoff: time.Millisecond})
						call.ExecuteNS = time.Since(began).Nanoseconds()
						permit.Release()
					}
				}
				call.Completion = time.Now()
			}
		}()
	}
	close(start)
	wg.Wait()
	elapsed := time.Since(started)
	// A failed assertion must not erase its calls, attempts and final observation.
	// Observer cleanup has a separate bound; the 90-second execution deadline is unchanged.
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		observe, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		copyHarness := *h
		copyHarness.ctx = observe
		state, receipts, err := independentSnapshot(&copyHarness, initial.Bounds)
		detail := map[string]any{"failed": true, "mode": mode, "strategy": strategy, "seed": seed, "history": calls, "initial": initial, "final": state, "receipts": receipts, "execution_context_error": fmt.Sprint(h.ctx.Err()), "observer_error": fmt.Sprint(err)}
		dir := os.Getenv("ACTIONGUARD_HISTORY_DIR")
		if dir == "" {
			t.Error("failure evidence directory missing")
			return
		}
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Error(err)
			return
		}
		raw, err := json.MarshalIndent(detail, "", "  ")
		if err != nil {
			t.Error(err)
			return
		}
		if err := os.WriteFile(filepath.Join(dir, "failure_"+mode+"_"+strategy+".json"), raw, 0600); err != nil {
			t.Error(err)
		}
	})
	if e = gate.Shutdown(h.ctx); e != nil {
		t.Fatal(e)
	}
	final, receipts, e := independentSnapshot(h, initial.Bounds)
	if e != nil {
		t.Fatal(e)
	}
	// Independent accounting from acknowledged calls, not production mutation code.
	expected := initial
	for _, call := range calls {
		if call.AdmissionError != "" {
			continue
		}
		if call.Result.Status != Committed && call.Result.Status != Rejected && call.Result.Status != Exhausted {
			t.Errorf("unexpected failure-free outcome %+v", call)
		}
		if call.Result.Status != Committed {
			continue
		}
		modelOps := []oracle.Op{}
		if call.Operation.Counter {
			for _, k := range call.Operation.Keys {
				modelOps = append(modelOps, oracle.Op{Kind: "add_counter", Key: oracle.Key{Resource: "credits", Tenant: "tenant", Parts: []string{k}}, Delta: call.Operation.Delta})
			}
		}
		if call.Operation.Range {
			modelOps = append(modelOps, oracle.Op{Kind: "reserve_interval", Key: oracle.Key{Resource: "calendar", Tenant: "tenant", Parts: []string{call.Operation.Keys[0]}}, Start: call.Operation.Start, End: call.Operation.End})
		}
		var ok bool
		expected, ok, _ = oracle.Apply(expected, oracle.Action{ID: call.ID, Ops: modelOps})
		if !ok {
			t.Fatal("acknowledged effect cannot replay")
		}
		if strategy != "B" && strategy != "C" && receipts[call.ID] != "committed" {
			t.Fatal("receipt missing")
		}
	}
	if !oracle.Equivalent(expected, final) || oracle.Invariants(final).Status != "PASS" {
		t.Fatal("independent final state mismatch")
	}
	h.oracle()
	assertHygiene(t, h)
	record := map[string]any{"version": "actionguard.phase4-pilot/v1", "mode": mode, "strategy": strategy, "seed": seed, "clients": clients, "pool": pool, "warmup": false, "repetition": 0, "traffic": "closed_loop", "comparison_scope": "execution boundary; prebound inputs; no final hypothesis decision", "equivalent_protocol": strategy != "B" && strategy != "C", "elapsed_ns": elapsed.Nanoseconds(), "initial": initial, "history": calls, "final": final, "receipts": receipts, "invariants": oracle.Invariants(final), "gate": gate.Snapshot(), "gate_config": cfg}
	dir := os.Getenv("ACTIONGUARD_HISTORY_DIR")
	if dir == "" {
		t.Fatal("ACTIONGUARD_HISTORY_DIR required")
	}
	if e = os.MkdirAll(dir, 0700); e != nil {
		t.Fatal(e)
	}
	raw, _ := json.MarshalIndent(record, "", "  ")
	if e = os.WriteFile(filepath.Join(dir, "pilot_"+mode+"_"+strategy+".json"), raw, 0600); e != nil {
		t.Fatal(e)
	}
}
