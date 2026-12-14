//go:build postgres

package postgres

import (
	"actionguard.dev/actionguard/validation/oracle"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// This test cannot restart the existing shared test instance. The Phase 2C runner
// creates a new disposable cluster and supplies a private ownership marker and
// independently verified system identifier. Missing authority is a failure, never
// a skipped test. Quick profiles record this required campaign as BLOCKED.
func TestPhase2CPostgresRestart(t *testing.T) {
	evidence := map[string]any{"phase": "ownership", "mechanism": "real immediate restart of runner-owned disposable PostgreSQL", "started_at": time.Now().UTC().Format(time.RFC3339Nano)}
	t.Cleanup(func() {
		evidence["failed"] = t.Failed()
		evidence["finished_at"] = time.Now().UTC().Format(time.RFC3339Nano)
		faultEvidence(t, evidence)
	})
	data := os.Getenv("AG2C_DISPOSABLE_DATA")
	token := os.Getenv("AG2C_DISPOSABLE_TOKEN")
	bin := os.Getenv("AG2C_PG_BIN")
	if data == "" || token == "" || bin == "" {
		t.Fatal("restart requires the runner-owned disposable cluster")
	}
	real, e := filepath.EvalSymlinks(data)
	if e != nil || real != data || filepath.Base(real) != "data" || !strings.HasPrefix(filepath.Base(filepath.Dir(real)), "ag2c-") {
		t.Fatal("unrecognized disposable data path")
	}
	markerBytes, e := os.ReadFile(filepath.Join(filepath.Dir(real), "owned.json"))
	if e != nil {
		t.Fatal(e)
	}
	var marker struct {
		Token    string `json:"token"`
		Data     string `json:"data"`
		SystemID string `json:"system_id"`
	}
	if e = json.Unmarshal(markerBytes, &marker); e != nil || marker.Token != token || marker.Data != real {
		t.Fatal("disposable ownership marker mismatch")
	}
	h := newHarness(t, "16")
	var systemID string
	if e = h.owner.pool.QueryRowContext(h.ctx, "SELECT system_identifier::text FROM pg_control_system()").Scan(&systemID); e != nil || systemID != marker.SystemID {
		t.Fatal("restart target is not the runner-owned instance")
	}
	evidence["system_id"] = systemID
	evidence["phase"] = "prepare"
	p := h.plan("restart", add(), reserve())
	h.seed("a", 8)
	initial, _, e := independentSnapshot(h, map[string]int64{"credits": 16})
	if e != nil {
		t.Fatal(e)
	}
	evidence["initial"] = initial
	block, e := prefixBlocker(t, h)
	if e != nil {
		t.Fatal(e)
	}
	defer block.release()
	cmd, scanner := startWorker(t, h, p)
	worker := blockedBy(t, h, block.pid)
	// Restart only the separately initialized, marker-matched cluster. Immediate
	// shutdown deliberately forces PostgreSQL recovery; this is not a driver mock.
	evidence["terminated_backend"] = worker
	evidence["phase"] = "restart"
	dir := os.Getenv("ACTIONGUARD_HISTORY_DIR")
	if e = os.MkdirAll(dir, 0700); e != nil {
		t.Fatal(e)
	}
	args := []string{"-D", real, "-l", filepath.Join(filepath.Dir(real), "postgres.log"), "-m", "immediate", "-w", "restart"}
	evidence["pg_ctl_args"] = args
	started := time.Now()
	code, controlErr := runLifecycle(h.ctx, filepath.Join(bin, "pg_ctl"), args, filepath.Join(dir, "restart-command.log"))
	evidence["pg_ctl_exit_code"], evidence["pg_ctl_elapsed_ms"] = code, time.Since(started).Milliseconds()
	if controlErr != nil {
		evidence["pg_ctl_error"] = controlErr.Error()
		t.Fatalf("owned restart: %v (see restart-command.log)", controlErr)
	}
	evidence["phase"] = "interrupted_worker"
	// Await the real pre-COMMIT disconnect result; do not replace it with a mock or
	// kill a successfully recovered worker before its classification is recorded.
	type childReport struct {
		result Result
		lines  []string
		err    error
	}
	done := make(chan childReport, 1)
	go func() {
		report := childReport{}
		found := false
		for scanner.Scan() {
			line := scanner.Text()
			report.lines = append(report.lines, line)
			if strings.HasPrefix(line, "AG2C_RESULT ") {
				found = true
				report.err = json.Unmarshal([]byte(strings.TrimPrefix(line, "AG2C_RESULT ")), &report.result)
			}
		}
		if scanErr := scanner.Err(); scanErr != nil {
			report.err = scanErr
		}
		if waitErr := cmd.Wait(); waitErr != nil {
			report.err = waitErr
		}
		if !found && report.err == nil {
			report.err = fmt.Errorf("worker omitted structured outcome")
		}
		done <- report
	}()
	var child childReport
	select {
	case child = <-done:
	case <-h.ctx.Done():
		_ = cmd.Process.Kill()
		child = <-done
		t.Fatalf("worker exit: %v", h.ctx.Err())
	}
	evidence["worker_output"], evidence["worker_result"] = child.lines, child.result
	if child.err != nil {
		t.Fatal("worker exit", child.err)
	}
	if child.result.Status != Infrastructure || child.result.AutomaticRetryEligible || child.result.BusinessAttempts != 1 {
		t.Fatalf("unexpected pre-commit disconnect: %+v", child.result)
	}
	block.release()
	evidence["phase"] = "pool_recovery"
	// Reuse both existing pools; only read-only health probes are polled. This
	// does not replay a business transaction after a possibly ambiguous commit.
	recovery, cancel := context.WithTimeout(h.ctx, 10*time.Second)
	defer cancel()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for _, db := range []*DB{h.owner, h.runtime} {
		for {
			e = db.pool.PingContext(recovery)
			if e == nil {
				break
			}
			select {
			case <-recovery.Done():
				t.Fatal("owned pool did not recover", e)
			case <-ticker.C:
			}
		}
	}
	var recoveredSystemID string
	if e = h.owner.pool.QueryRowContext(h.ctx, "SELECT system_identifier::text FROM pg_control_system()").Scan(&recoveredSystemID); e != nil || recoveredSystemID != systemID {
		t.Fatal("recovery authority changed", recoveredSystemID, e)
	}
	evidence["recovered_system_id"] = recoveredSystemID
	evidence["phase"] = "durable_state"
	recovered, _, e := independentSnapshot(h, initial.Bounds)
	if e != nil {
		t.Fatal(e)
	}
	evidence["after_crash"] = recovered
	if !oracle.Equivalent(initial, recovered) {
		t.Fatal("crash retained a mutation prefix")
	}
	if h.value("a") != 8 {
		t.Fatal("uncommitted prefix survived crash recovery")
	}
	var status string
	if e = h.owner.pool.QueryRowContext(h.ctx, "SELECT status FROM "+qualified(h.owner.schema, "requests")+" WHERE request_key='child'").Scan(&status); e != nil || status != "accepted" {
		t.Fatal("durable admission did not survive", status, e)
	}
	evidence["admission_after_recovery"] = status
	b := h.bound(p, "child", "a", "-1", "", "")
	before := h.runtime.Reconcile(h.ctx, "tenant", "child", b.Fingerprint())
	evidence["reconcile_before_reexecution"] = before
	if before.Status != Unknown || before.Code != "no_committed_receipt" {
		t.Fatal("accepted receipt misclassified", before)
	}
	evidence["phase"] = "same_identity_reexecution"
	result := h.run(b)
	evidence["reexecution_result"] = result
	requireStatus(t, result, Committed)
	replay := h.runtime.Reconcile(h.ctx, "tenant", "child", b.Fingerprint())
	evidence["reconcile_after_reexecution"] = replay
	requireStatus(t, replay, Replayed)
	requireStatus(t, h.run(b), Replayed)
	final, receipts, e := independentSnapshot(h, initial.Bounds)
	if e != nil {
		t.Fatal(e)
	}
	expected, ok, _ := oracle.Apply(initial, oracle.Action{ID: "child", Ops: []oracle.Op{
		{Kind: "add_counter", Key: oracle.Key{Resource: "credits", Tenant: "tenant", Parts: []string{"a"}}, Delta: -1},
		{Kind: "reserve_interval", Key: oracle.Key{Resource: "calendar", Tenant: "tenant", Parts: []string{"a"}}, Start: time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC).UnixMicro(), End: time.Date(2026, 12, 9, 13, 0, 0, 0, time.UTC).UnixMicro()},
	}})
	evidence["final"], evidence["receipts"], evidence["invariants"] = final, receipts, oracle.Invariants(final)
	if !ok || !oracle.Equivalent(expected, final) || receipts["child"] != "committed" {
		t.Fatal("recovery did not atomically apply exactly the intended stored effects")
	}
	if h.value("a") != 7 {
		t.Fatal("recovered same-identity execution incorrect")
	}
	h.oracle()
	assertHygiene(t, h)
	evidence["phase"] = "complete"
}
