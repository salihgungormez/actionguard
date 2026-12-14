//go:build postgres

package postgres

import (
	"actionguard.dev/actionguard/validation/oracle"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Only the runner-owned marker/system-ID-matched disposable cluster is eligible.
// This test adds the previously unexercised terminal receipt -> subsequent crash.
func TestPhase4TerminalReceiptCrash(t *testing.T) {
	data, token, bin := os.Getenv("AG2C_DISPOSABLE_DATA"), os.Getenv("AG2C_DISPOSABLE_TOKEN"), os.Getenv("AG2C_PG_BIN")
	real, e := filepath.EvalSymlinks(data)
	if e != nil || real != data || filepath.Base(real) != "data" || !strings.HasPrefix(filepath.Base(filepath.Dir(real)), "ag2c-") || token == "" || bin == "" {
		t.Fatal("owned disposable instance required")
	}
	raw, e := os.ReadFile(filepath.Join(filepath.Dir(real), "owned.json"))
	if e != nil {
		t.Fatal(e)
	}
	var marker struct {
		Token    string `json:"token"`
		Data     string `json:"data"`
		SystemID string `json:"system_id"`
	}
	if json.Unmarshal(raw, &marker) != nil || marker.Token != token || marker.Data != data || marker.SystemID == "" {
		t.Fatal("owned marker mismatch")
	}
	h := newHarness(t, "16")
	var system string
	if e = h.owner.pool.QueryRowContext(h.ctx, "SELECT system_identifier::text FROM pg_control_system()").Scan(&system); e != nil || system != marker.SystemID {
		t.Fatal("wrong instance", e)
	}
	var fsync, full string
	if e = h.owner.pool.QueryRowContext(h.ctx, "SELECT current_setting('fsync'),current_setting('full_page_writes')").Scan(&fsync, &full); e != nil || fsync != "on" || full != "on" {
		t.Fatal("owned crash durability assumptions not established", fsync, full, e)
	}
	p := h.plan("terminal_crash", add(), reserve())
	h.seed("a", 8)
	b := h.bound(p, "terminal", "a", "-1", "", "")
	result := h.run(b)
	requireStatus(t, result, Committed)
	before, receipts, e := independentSnapshot(h, map[string]int64{"credits": 16})
	if e != nil || h.value("a") != 7 || len(before.Reservations) != 1 || receipts["terminal"] != "committed" {
		t.Fatal("missing pre-crash terminal state", e)
	}
	evidence := map[string]any{"system_id": system, "before": before, "before_receipts": receipts, "commit_result": result, "phase": "restart", "fsync": fsync, "full_page_writes": full}
	t.Cleanup(func() { evidence["failed"] = t.Failed(); faultEvidence(t, evidence) })
	args := []string{"-D", real, "-l", filepath.Join(filepath.Dir(real), "postgres.log"), "-m", "immediate", "-w", "restart"}
	dir := os.Getenv("ACTIONGUARD_HISTORY_DIR")
	if dir == "" {
		t.Fatal("evidence directory required")
	}
	if e = os.MkdirAll(dir, 0700); e != nil {
		t.Fatal(e)
	}
	started := time.Now()
	code, e := runLifecycle(h.ctx, filepath.Join(bin, "pg_ctl"), args, filepath.Join(dir, "terminal-restart.log"))
	evidence["exit_code"], evidence["restart_ms"] = code, time.Since(started).Milliseconds()
	if e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithTimeout(h.ctx, 10*time.Second)
	defer cancel()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for _, db := range []*DB{h.owner, h.runtime} {
		for db.pool.PingContext(ctx) != nil {
			select {
			case <-ctx.Done():
				t.Fatal("existing pool did not recover")
			case <-ticker.C:
			}
		}
	}
	var afterID string
	if e = h.owner.pool.QueryRowContext(h.ctx, "SELECT system_identifier::text FROM pg_control_system()").Scan(&afterID); e != nil || afterID != system {
		t.Fatal("authority changed", e)
	}
	after, afterReceipts, e := independentSnapshot(h, before.Bounds)
	if e != nil || !oracle.Equivalent(before, after) || afterReceipts["terminal"] != "committed" {
		t.Fatal("terminal commit or receipt lost", e)
	}
	reconciled := h.runtime.Reconcile(h.ctx, "tenant", "terminal", b.Fingerprint())
	replayed := h.run(b)
	requireStatus(t, reconciled, Replayed)
	requireStatus(t, replayed, Replayed)
	final, _, e := independentSnapshot(h, before.Bounds)
	if e != nil || !oracle.Equivalent(before, final) || oracle.Invariants(final).Status != "PASS" {
		t.Fatal("replay changed committed state", e)
	}
	evidence["after"], evidence["after_receipts"], evidence["reconciliation"], evidence["replay"], evidence["phase"] = after, afterReceipts, reconciled, replayed, "complete"
	h.oracle()
	assertHygiene(t, h)
}
