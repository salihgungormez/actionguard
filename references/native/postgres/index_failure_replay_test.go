//go:build postgres

package postgres

import (
	"actionguard.dev/actionguard/validation/oracle"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// This is an additional observed copy of the failing workload, not a replacement
// for the original sealed runCampaign regression. Inputs/pool/retry/timeout and
// healthy-progress assertions remain unchanged. No scheduling is introduced.
func TestIndexedFailureObservedReplay(t *testing.T) {
	const clients = 16
	const seed int64 = 20261209
	h := newHarness(t, "16")
	p := h.plan("campaign", readReservations(), reserve())
	h.seed("a", 8)
	trace := failureInstrument(t, h, 16)
	records := make([]oracle.Record, clients)
	prepared := make([]*Bound, clients)
	rng := rand.New(rand.NewSource(seed))
	for i := range prepared {
		delta := int64(1)
		if rng.Intn(2) == 0 {
			delta = -1
		}
		raw := input("a", strconv.FormatInt(delta, 10), "2026-12-09T12:00:00Z", "2026-12-09T13:00:00Z", "unused")
		b, e := p.Bind(raw, "tenant", fmt.Sprint("intent_", i))
		if e != nil {
			t.Fatal(e)
		}
		prepared[i] = b
		key := oracle.Key{Resource: "calendar", Tenant: "tenant", Parts: []string{"a"}}
		records[i] = oracle.Record{CallID: fmt.Sprint("call_", i), Action: oracle.Action{ID: fmt.Sprint("intent_", i), Ops: []oracle.Op{{Kind: "read_reservations", Key: key, Delta: delta, Start: 1796817600000000, End: 1796821200000000}, {Kind: "reserve_interval", Key: key, Delta: delta, Start: 1796817600000000, End: 1796821200000000}}}, Input: raw, Fingerprint: b.Fingerprint()}
	}
	var clock atomic.Uint64
	var ready, done sync.WaitGroup
	barrier := make(chan struct{})
	ready.Add(clients)
	done.Add(clients)
	start := time.Now()
	for i := range prepared {
		go func(i int) {
			defer done.Done()
			ready.Done()
			<-barrier
			records[i].Invocation = clock.Add(1)
			ctx := context.WithValue(h.ctx, failureCallKey{}, records[i].CallID)
			r := h.runtime.ExecuteAdmissionV2(ctx, prepared[i], RetryPolicy{MaxAttempts: 20, Backoff: time.Millisecond})
			records[i].Completion = clock.Add(1)
			records[i].Status = string(r.Status)
			records[i].Code = r.Code
			records[i].SQLState = r.SQLState
			records[i].Constraint = r.Constraint
			records[i].AdmissionAttempts = r.AdmissionAttempts
			records[i].BusinessAttempts = r.BusinessAttempts
		}(i)
	}
	ready.Wait()
	close(barrier)
	done.Wait()
	initial := oracle.State{Bounds: map[string]int64{"credits": 16}, Counters: map[string]int64{(oracle.Key{Resource: "credits", Tenant: "tenant", Parts: []string{"a"}}).String(): 8}, Reservations: []oracle.Range{}}
	final, receipts, e := independentSnapshot(h, initial.Bounds)
	for i := range records {
		records[i].Receipt = receipts[records[i].Action.ID]
	}
	checks := []oracle.Check{oracle.Invariants(final), oracle.Reconcile(initial, final, records), oracle.Search(initial, final, records, false, 1000000), oracle.Search(initial, final, records, true, 1000000)}
	// Evidence is persisted BEFORE any failure assertion, including Infrastructure.
	raw, rawErr := failureSQLRows(h)
	saveFailureEvidence(t, map[string]any{"schema": h.owner.schema, "seed": seed, "clients": clients, "pool_max": 16, "pool_idle": 8, "retry_attempts": 20, "backoff_ns": int64(time.Millisecond), "execution_deadline_ns": int64(30 * time.Second), "socket_io_ceiling_ns": int64(15 * time.Second), "initial": initial, "final": final, "history": records, "checks": checks, "snapshot_error": fmt.Sprint(e), "rows_error": fmt.Sprint(rawErr), "rows": raw, "driver_errors": failureErrors(trace), "elapsed_ns": time.Since(start).Nanoseconds(), "instrumentation": "test-only observer; not an uninstrumented timing reproduction"})
	if e != nil || rawErr != nil {
		t.Fatal("independent snapshots", e, rawErr)
	}
	for _, check := range checks[:2] {
		if check.Status != "PASS" {
			t.Fatal(check)
		}
	}
	progress := 0
	for _, r := range records {
		if r.Status == "infrastructure" || r.Status == "stale" || r.Status == "invalid" {
			t.Fatal("original unexpected-outcome assertion retained", r)
		}
		if r.AdmissionAttempts > 20 || r.BusinessAttempts > 20 {
			t.Fatal("retry budget changed", r)
		}
		if r.Receipt == "committed" {
			progress++
		}
	}
	if progress == 0 {
		t.Fatal("original healthy-progress assertion retained")
	}
	h.oracle()
	assertHygiene(t, h)
}

func TestIndexedFailureControlledTransport(t *testing.T) {
	h := newHarness(t, "16")
	p := h.plan("transport_control", add())
	h.seed("a", 8)
	trace := failureInstrument(t, h, 16)
	lock, e := h.owner.begin(h.ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer rollback(lock)
	var value int64
	if e = lock.QueryRowContext(h.ctx, "SELECT value FROM "+table(h.owner.schema, "credits")+" WHERE tenant_id='tenant' AND key_tuple=$1 FOR UPDATE", oracleKey("a")).Scan(&value); e != nil {
		t.Fatal(e)
	}
	blocker := backend(t, h.ctx, lock)
	b := h.bound(p, "transport", "a", "-1", "", "")
	done := make(chan Result, 1)
	start := time.Now()
	go func() {
		done <- h.runtime.ExecuteAdmissionV2(context.WithValue(h.ctx, failureCallKey{}, "transport"), b, RetryPolicy{MaxAttempts: 20, Backoff: time.Millisecond})
	}()
	waiter := blockedBy(t, h, blocker) // observed real lock wait, not sleep synchronization
	var r Result
	select {
	case r = <-done:
	case <-h.ctx.Done():
		rollback(lock)
		t.Fatal("bounded transport failed to return", h.ctx.Err())
	}
	elapsed := time.Since(start).Nanoseconds()
	rollback(lock)
	raw, rawErr := failureSQLRows(h)
	reconciled := h.runtime.Reconcile(h.ctx, "tenant", "transport", b.Fingerprint())
	foundTimeout := false
	events := failureErrors(trace)
	for _, event := range events {
		if event["network_timeout"] == true && event["context_error"] == "" {
			foundTimeout = true
		}
	}
	saveFailureEvidence(t, map[string]any{"mechanism": "real PostgreSQL row wait beyond the unchanged fixed socket ceiling; owner transaction deliberately holds counter lock", "blocker_pid": blocker, "waiter_pid": waiter, "result": r, "elapsed_ns": elapsed, "rows": raw, "rows_error": fmt.Sprint(rawErr), "reconciled": reconciled, "driver_errors": failureErrors(trace), "found_unexpired_context_network_timeout": foundTimeout, "expected_failure_injected": true})
	if rawErr != nil {
		t.Fatal(rawErr)
	}
	if !foundTimeout || r.Status != Infrastructure || r.SQLState != "" || r.AutomaticRetryEligible || r.BusinessAttempts != 1 {
		t.Fatal("expected bounded precommit transport failure not demonstrated", r, events)
	}
	if h.value("a") != 8 || reconciled.Status != Unknown {
		t.Fatal("transport control changed effects or forged receipt", reconciled)
	}
	var count int
	if e = h.owner.pool.QueryRowContext(h.ctx, "SELECT count(*) FROM "+table(h.owner.schema, "calendar")).Scan(&count); e != nil || count != 0 {
		t.Fatal(count, e)
	}
	assertHygiene(t, h)
}
func failureSQLRows(h *harness) (map[string][]json.RawMessage, error) {
	rowsByTable := map[string][]json.RawMessage{}
	for _, name := range []string{"r_credits", "r_calendar", "requests", "head"} {
		rows, e := h.owner.pool.QueryContext(h.ctx, "SELECT row_to_json(x)::text FROM "+qualified(h.owner.schema, name)+" x ORDER BY row_to_json(x)::text")
		if e != nil {
			return rowsByTable, e
		}
		data := []json.RawMessage{}
		for rows.Next() {
			var raw string
			if e = rows.Scan(&raw); e != nil {
				rows.Close()
				return rowsByTable, e
			}
			data = append(data, json.RawMessage(raw))
		}
		e = rows.Err()
		rows.Close()
		if e != nil {
			return rowsByTable, e
		}
		rowsByTable[name] = data
	}
	// Independently check stored identity/plan bytes rather than trusting result FPs.
	rows, e := h.owner.pool.QueryContext(h.ctx, "SELECT fingerprint,request_identity,plan_digest,plan FROM "+qualified(h.owner.schema, "requests"))
	if e != nil {
		return rowsByTable, e
	}
	defer rows.Close()
	digest := func(domain string, b []byte) string {
		payload := append(append([]byte(domain), 0), b...)
		sum := sha256.Sum256(payload)
		return "sha256:" + hex.EncodeToString(sum[:])
	}
	for rows.Next() {
		var fp, pd string
		var id, plan []byte
		if e = rows.Scan(&fp, &id, &pd, &plan); e != nil {
			return rowsByTable, e
		}
		if digest("actionguard.request/v1", id) != fp || digest("actionguard.postgres/v1", plan) != pd {
			return rowsByTable, fmt.Errorf("stored binding hash mismatch")
		}
	}
	return rowsByTable, rows.Err()
}
func saveFailureEvidence(t *testing.T, v any) {
	t.Helper()
	raw, e := json.MarshalIndent(v, "", "  ")
	if e != nil {
		t.Fatal(e)
	}
	dir := os.Getenv("ACTIONGUARD_HISTORY_DIR")
	if dir == "" {
		t.Fatal("ACTIONGUARD_HISTORY_DIR required")
	}
	if e = os.MkdirAll(dir, 0700); e != nil {
		t.Fatal(e)
	}
	name := filepath.Join(dir, t.Name()+".json")
	f, e := os.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if e != nil {
		t.Fatal(e)
	}
	_, e = f.Write(append(raw, '\n'))
	closeErr := f.Close()
	if e != nil || closeErr != nil {
		t.Fatal(e, closeErr)
	}
}

func failureErrors(tr *failureTrace) []map[string]any {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	out := make([]map[string]any, len(tr.events))
	for i, e := range tr.events {
		m := map[string]any{}
		for k, v := range e {
			m[k] = v
		}
		out[i] = m
	}
	return out
}
