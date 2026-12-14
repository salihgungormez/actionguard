//go:build postgres

package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"github.com/lib/pq"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type admissionHistory struct {
	Index       int    `json:"index"`
	Protocol    string `json:"protocol"`
	InputDelta  string `json:"delta"`
	Fingerprint string `json:"fingerprint"`
	InvokedNS   int64  `json:"invoked_ns"`
	CompletedNS int64  `json:"completed_ns"`
	Result      Result `json:"result"`
}

func admissionEvidence(t *testing.T, body any) {
	t.Helper()
	raw, e := json.MarshalIndent(body, "", "  ")
	if e != nil {
		t.Fatal(e)
	}
	t.Log(string(raw))
	dir := os.Getenv("ACTIONGUARD_HISTORY_DIR")
	if dir != "" {
		if e = os.MkdirAll(dir, 0700); e != nil {
			t.Fatal(e)
		}
		path := filepath.Join(dir, fmt.Sprintf("v2-%d-%d.json", os.Getpid(), testSerial.Add(1)))
		f, e := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if e != nil {
			t.Fatal(e)
		}
		_, e = f.Write(raw)
		ce := f.Close()
		if e != nil || ce != nil {
			t.Fatal(e, ce)
		}
	}
}
func TestAdmissionV2DuplicateCompatibility(t *testing.T) {
	for _, conflict := range []bool{false, true} {
		t.Run(fmt.Sprintf("conflicting_%v", conflict), func(t *testing.T) {
			h := newHarness(t, "100")
			p := h.plan("duplicate", add())
			h.seed("a", 50)
			const clients = 16
			history := make([]admissionHistory, clients)
			bounds := make([]*Bound, clients)
			start := make(chan struct{})
			var wg sync.WaitGroup
			for i := 0; i < clients; i++ {
				delta := "-1"
				if conflict && i%2 == 1 {
					delta = "-2"
				}
				bounds[i] = h.bound(p, "same_request", "a", delta, "", "")
				history[i] = admissionHistory{Index: i, InputDelta: delta, Fingerprint: bounds[i].Fingerprint(), Protocol: "V2"}
				if i%2 == 0 {
					history[i].Protocol = "V1"
				}
			}
			clock := time.Now()
			for i := 0; i < clients; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					<-start
					history[i].InvokedNS = time.Since(clock).Nanoseconds()
					if history[i].Protocol == "V1" {
						history[i].Result = h.runtime.Execute(h.ctx, bounds[i], RetryPolicy{MaxAttempts: 20, Backoff: time.Millisecond})
					} else {
						history[i].Result = h.runtime.ExecuteAdmissionV2(h.ctx, bounds[i], RetryPolicy{MaxAttempts: 20, Backoff: time.Millisecond})
					}
					history[i].CompletedNS = time.Since(clock).Nanoseconds()
				}(i)
			}
			close(start)
			wg.Wait()
			defer func() {
				admissionEvidence(t, map[string]any{"scenario": "duplicate_raw_history", "conflicting": conflict, "history": history, "test_failed": t.Failed()})
			}()
			committed := 0
			expected := int64(50)
			winner := ""
			for _, v := range history {
				switch v.Result.Status {
				case Committed:
					committed++
					winner = v.Fingerprint
					if v.InputDelta == "-1" {
						expected--
					} else {
						expected -= 2
					}
				case Replayed, Rejected, Exhausted:
				default:
					t.Fatalf("unexpected outcome %+v", v)
				}
				if v.Result.Status == Rejected && (!conflict || v.Result.Code != "request_identity_mismatch") {
					t.Fatal(v)
				}
				if v.Result.AdmissionAttempts > 20 || v.Result.BusinessAttempts > 20 {
					t.Fatal("retry budget", v)
				}
			}
			if committed != 1 || h.value("a") != expected {
				t.Fatalf("atomic duplicate state commits=%d value=%d expected=%d", committed, h.value("a"), expected)
			}
			var fp, status string
			var count int
			if e := h.owner.pool.QueryRowContext(h.ctx, "SELECT fingerprint,status FROM "+qualified(h.owner.schema, "requests")+" WHERE tenant_id='tenant' AND request_key='same_request'").Scan(&fp, &status); e != nil {
				t.Fatal(e)
			}
			if fp != winner || status != "committed" {
				t.Fatal("receipt mismatch", fp, status, winner)
			}
			if e := h.owner.pool.QueryRowContext(h.ctx, "SELECT count(*) FROM "+qualified(h.owner.schema, "requests")).Scan(&count); e != nil || count != 1 {
				t.Fatal(count, e)
			}
			for _, v := range history {
				if v.Result.Status == Replayed && v.Fingerprint != winner {
					t.Fatal("replayed different payload")
				}
				if v.Result.Status == Rejected && v.Fingerprint == winner {
					t.Fatal("rejected winner identity")
				}
			}
			h.oracle()
			admissionEvidence(t, map[string]any{"scenario": "mixed_v1_v2_duplicates", "conflicting": conflict, "clients": clients, "history": history, "final_counter": h.value("a"), "receipt_fingerprint": fp, "receipt_status": status, "oracle": "PASS"})
		})
	}
}
func TestAdmissionV2CrossTenant(t *testing.T) {
	h := newHarness(t, "100")
	p := h.plan("tenant", add())
	h.seed("a", 50)
	if e := h.owner.SeedCounter(h.ctx, "credits", "other", []string{"a"}, 60); e != nil {
		t.Fatal(e)
	}
	for _, tenant := range []string{"tenant", "other"} {
		b, e := p.Bind(input("a", "-1", "", "", ""), tenant, "same_key")
		if e != nil {
			t.Fatal(e)
		}
		requireStatus(t, h.runtime.ExecuteAdmissionV2(h.ctx, b, RetryPolicy{MaxAttempts: 20}), Committed)
	}
	var a, b, count int64
	if e := h.owner.pool.QueryRowContext(h.ctx, "SELECT value FROM "+table(h.owner.schema, "credits")+" WHERE tenant_id='other' AND key_tuple=$1", oracleKey("a")).Scan(&b); e != nil {
		t.Fatal(e)
	}
	a = h.value("a")
	if e := h.owner.pool.QueryRowContext(h.ctx, "SELECT count(*) FROM "+qualified(h.owner.schema, "requests")+" WHERE request_key='same_key' AND status='committed'").Scan(&count); e != nil || count != 2 || a != 49 || b != 59 {
		t.Fatal(a, b, count, e)
	}
	h.oracle()
	admissionEvidence(t, map[string]any{"scenario": "cross_tenant", "tenant_counter": a, "other_counter": b, "receipts": count, "oracle": "PASS"})
}
func TestAdmissionV2AdmissionCommitUncertainty(t *testing.T) {
	for _, delivered := range []bool{false, true} {
		t.Run(fmt.Sprintf("delivered_%v", delivered), func(t *testing.T) {
			h := newHarness(t, "100")
			p := h.plan("unknown_admission", add())
			h.seed("a", 50)
			b := h.bound(p, "unknown_admission", "a", "-1", "", "")
			cfg, e := pq.NewConfig(os.Getenv("ACTIONGUARD_TEST_DSN"))
			if e != nil {
				t.Fatal(e)
			}
			cfg.User = h.role
			cfg.Password = "actionguard_test_only"
			cfg.Runtime = map[string]string{"search_path": "pg_catalog,pg_temp", "timezone": "UTC", "synchronous_commit": "on"}
			cfg.ConnectTimeout = 5 * time.Second
			connector, e := pq.NewConnectorConfig(cfg)
			if e != nil {
				t.Fatal(e)
			}
			cut := &commitCut{delivered: delivered, target: 1}
			connector.Dialer(cutDialer{cut})
			pool := sql.OpenDB(connector)
			pool.SetMaxOpenConns(1)
			defer pool.Close()
			db := &DB{pool: pool, schema: h.owner.schema}
			r := db.ExecuteAdmissionV2(h.ctx, b, RetryPolicy{MaxAttempts: 20})
			requireStatus(t, r, Unknown)
			if r.AdmissionAttempts != 1 || r.BusinessAttempts != 0 || cut.commits.Load() != 1 || h.value("a") != 50 {
				t.Fatal("blind retry or business execution", r, cut.commits.Load())
			}
			if delivered && !cut.observed.Load() {
				t.Fatal("real admission COMMIT not observed")
			}
			var n int
			if e = h.owner.pool.QueryRowContext(h.ctx, "SELECT count(*) FROM "+qualified(h.owner.schema, "requests")+" WHERE request_key=$1 AND status='accepted'", b.key).Scan(&n); e != nil {
				t.Fatal(e)
			}
			if (delivered && n != 1) || (!delivered && n != 0) {
				t.Fatal("durable admission branch", delivered, n)
			}
			reconciled := h.runtime.Reconcile(h.ctx, b.tenant, b.key, b.Fingerprint())
			requireStatus(t, reconciled, Unknown)
			resumed := h.runtime.ExecuteAdmissionV2(h.ctx, b, RetryPolicy{MaxAttempts: 20})
			requireStatus(t, resumed, Committed)
			if h.value("a") != 49 {
				t.Fatal("lost/duplicated recovery")
			}
			requireStatus(t, h.runtime.Execute(h.ctx, b, RetryPolicy{MaxAttempts: 20}), Replayed)
			h.oracle()
			admissionEvidence(t, map[string]any{"scenario": "admission_commit_loss", "delivered": delivered, "unknown_result": r, "reconciled": reconciled, "resumed": resumed, "accepted_before_resumption": n, "final_counter": h.value("a"), "oracle": "PASS"})
		})
	}
}
func TestAdmissionV2TentativeRollbackAndReplay(t *testing.T) {
	h := newHarness(t, "100")
	p := h.plan("rollback", add())
	h.seed("a", 50)
	b := h.bound(p, "rollback", "a", "-1", "", "")
	// A malformed token is permitted only in this package-private test. The new
	// row must roll back when the unchanged runtime stale-token check fails.
	badPlan := *p
	badPlan.token.Epoch++
	bad := *b
	bad.plan = &badPlan
	requireStatus(t, h.runtime.ExecuteAdmissionV2(h.ctx, &bad, RetryPolicy{MaxAttempts: 1}), Stale)
	var n int
	if e := h.owner.pool.QueryRowContext(h.ctx, "SELECT count(*) FROM "+qualified(h.owner.schema, "requests")+" WHERE request_key=$1", b.key).Scan(&n); e != nil || n != 0 || h.value("a") != 50 {
		t.Fatal("tentative insert escaped rollback", n, e)
	}
	ctx, cancel := context.WithCancel(h.ctx)
	cancel()
	r := h.runtime.ExecuteAdmissionV2(ctx, b, RetryPolicy{MaxAttempts: 1})
	if r.Status != Canceled {
		t.Fatal(r)
	}
	requireStatus(t, h.runtime.ExecuteAdmissionV2(h.ctx, b, RetryPolicy{MaxAttempts: 20}), Committed)
	requireStatus(t, h.runtime.Execute(h.ctx, b, RetryPolicy{MaxAttempts: 20}), Replayed)
	h.oracle()
	admissionEvidence(t, map[string]any{"scenario": "tentative_rollback", "rows_after_stale": n, "canceled": r, "final_counter": h.value("a"), "oracle": "PASS"})
}

func TestAdmissionV2Independent(t *testing.T) {
	h := newHarness(t, "100")
	p := h.plan("independent", add())
	const clients = 16
	history := make([]admissionHistory, clients)
	bounds := make([]*Bound, clients)
	var wg sync.WaitGroup
	barrier := make(chan struct{})
	clock := time.Now()
	for i := 0; i < clients; i++ {
		key := fmt.Sprintf("k%d", i)
		h.seed(key, 50)
		bounds[i] = h.bound(p, "request_"+key, key, "-1", "", "")
		history[i] = admissionHistory{Index: i, Protocol: "V2", InputDelta: "-1", Fingerprint: bounds[i].Fingerprint()}
	}
	capturedInitial, _, captureErr := independentSnapshot(h, map[string]int64{"credits": 100})
	if captureErr != nil {
		t.Fatal(captureErr)
	}
	defer func() {
		admissionEvidence(t, map[string]any{"scenario": "independent_raw", "seed": 20261211, "history": history, "test_failed": t.Failed()})
	}()
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-barrier
			history[i].InvokedNS = time.Since(clock).Nanoseconds()
			history[i].Result = h.runtime.ExecuteAdmissionV2(h.ctx, bounds[i], RetryPolicy{MaxAttempts: 20, Backoff: time.Millisecond})
			history[i].CompletedNS = time.Since(clock).Nanoseconds()
		}(i)
	}
	close(barrier)
	wg.Wait()
	capturedFinal, capturedReceipts, captureErr := independentSnapshot(h, map[string]int64{"credits": 100})
	if captureErr != nil {
		t.Fatal(captureErr)
	}
	admissionEvidence(t, map[string]any{"scenario": "independent_complete_history", "initial": capturedInitial, "history": history, "final": capturedFinal, "receipts": capturedReceipts})
	committed := 0
	for i, v := range history {
		expected := int64(50)
		switch v.Result.Status {
		case Committed:
			expected--
			committed++
		case Exhausted:
			if v.Result.SQLState != "40001" && v.Result.SQLState != "40P01" {
				t.Fatal(v)
			}
		default:
			t.Fatal(v)
		}
		if h.value(fmt.Sprintf("k%d", i)) != expected {
			t.Fatal("independent state mismatch", i)
		}
		var status string
		e := h.owner.pool.QueryRowContext(h.ctx, "SELECT status FROM "+qualified(h.owner.schema, "requests")+" WHERE tenant_id='tenant' AND request_key=$1", bounds[i].key).Scan(&status)
		if v.Result.Status == Committed {
			if e != nil || status != "committed" {
				t.Fatal("missing committed receipt", i, e)
			}
		} else if e == nil && status != "accepted" {
			t.Fatal("exhausted receipt", i, status)
		} else if e != nil && e != sql.ErrNoRows {
			t.Fatal(e)
		}
	}
	if committed == 0 {
		t.Fatal("no successful independent operation exercised")
	}
	h.oracle()
	admissionEvidence(t, map[string]any{"scenario": "independent_oracle", "committed": committed, "oracle": "PASS"})
}

func TestAdmissionV2InvisibleUniqueConflict(t *testing.T) {
	h := newHarness(t, "100")
	p := h.plan("snapshot", add())
	h.seed("a", 50)
	b := h.bound(p, "snapshot", "a", "-1", "", "")
	first, e := h.runtime.begin(h.ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer rollback(first)
	if _, e = h.runtime.fence(h.ctx, first, false); e != nil {
		t.Fatal(e)
	}
	var returned int
	if e = first.QueryRowContext(h.ctx, insertFirstQuery(h.runtime.schema), b.tenant, b.key, b.fingerprint, b.plan.Hash(), b.identity, b.plan.explanation, b.plan.program.Hash(), b.plan.token.Epoch).Scan(&returned); e != nil || returned != 1 {
		t.Fatal(returned, e)
	}
	pid := backend(t, h.ctx, first)
	second, e := h.runtime.begin(h.ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer rollback(second)
	if _, e = h.runtime.fence(h.ctx, second, false); e != nil {
		t.Fatal(e)
	}
	result := make(chan error, 1)
	go func() {
		var n int
		result <- second.QueryRowContext(h.ctx, insertFirstQuery(h.runtime.schema), b.tenant, b.key, b.fingerprint, b.plan.Hash(), b.identity, b.plan.explanation, b.plan.program.Hash(), b.plan.token.Epoch).Scan(&n)
	}()
	blockedBy(t, h, pid) // observe real lock wait before releasing the first inserter
	if e = first.Commit(); e != nil {
		t.Fatal(e)
	}
	e = <-result
	r := errorResult(e, false)
	if r.SQLState != "40001" || r.Status != Aborted || !r.AutomaticRetryEligible {
		t.Fatalf("expected frozen-snapshot serialization failure, got %v %+v", e, r)
	}
	rollback(second)
	if h.value("a") != 50 {
		t.Fatal("admission changed business state")
	}
	requireStatus(t, h.runtime.ExecuteAdmissionV2(h.ctx, b, RetryPolicy{MaxAttempts: 20}), Committed)
	if h.value("a") != 49 {
		t.Fatal("recovery effect")
	}
	h.oracle()
	admissionEvidence(t, map[string]any{"scenario": "invisible_unique_conflict", "sqlstate": r.SQLState, "classification": r, "oracle": "PASS"})
}
