//go:build postgres

package postgres

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"actionguard.dev/actionguard/compiler"
	"github.com/lib/pq"
)

func faultEvidence(t *testing.T, details any) {
	t.Helper()
	dir := os.Getenv("ACTIONGUARD_HISTORY_DIR")
	if dir == "" {
		t.Fatal("history directory required")
	}
	if e := os.MkdirAll(dir, 0700); e != nil {
		t.Fatal(e)
	}
	b, e := json.MarshalIndent(details, "", "  ")
	if e != nil {
		t.Fatal(e)
	}
	name := strings.NewReplacer("/", "_").Replace(t.Name()) + ".json"
	if e = os.WriteFile(filepath.Join(dir, name), append(b, '\n'), 0600); e != nil {
		t.Fatal(e)
	}
}
func prefixBlocker(t *testing.T, h *harness) (*sqlBlock, error) {
	t.Helper()
	tx, e := h.owner.begin(h.ctx)
	if e != nil {
		return nil, e
	}
	pid := backend(t, h.ctx, tx)
	if _, e = h.owner.fence(h.ctx, tx, false); e != nil {
		rollback(tx)
		return nil, e
	}
	_, e = tx.ExecContext(h.ctx, "INSERT INTO "+table(h.owner.schema, "calendar")+"(tenant_id,key_tuple,request_key,operation_index,during) VALUES('tenant',$1,'native_blocker',0,tstzrange('2026-12-09 12:00:00+00','2026-12-09 13:00:00+00','[)'))", oracleKey("a"))
	if e != nil {
		rollback(tx)
		return nil, e
	}
	return &sqlBlock{pid: pid, release: func() { rollback(tx) }}, nil
}

type sqlBlock struct {
	pid     int
	release func()
}

func waitBackendGone(t *testing.T, h *harness, pid int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(h.ctx, 5*time.Second)
	defer cancel()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var active bool
		e := h.owner.pool.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=$1 AND xact_start IS NOT NULL)", pid).Scan(&active)
		if e != nil {
			t.Fatal(e)
		}
		if !active {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("transaction/locks remained after failure")
		case <-ticker.C:
		}
	}
}
func TestPhase2CPartialProgressFaults(t *testing.T) {
	for _, mode := range []string{"context_cancel", "context_deadline", "statement_cancel", "terminate_backend", "statement_timeout", "lock_timeout"} {
		t.Run(mode, func(t *testing.T) {
			h := newHarness(t, "16")
			p := h.plan("partial", add(), reserve())
			h.seed("a", 8)
			block, e := prefixBlocker(t, h)
			if e != nil {
				t.Fatal(e)
			}
			defer block.release()
			db := h.runtime
			if mode == "statement_timeout" || mode == "lock_timeout" {
				cfg, e := pq.NewConfig(os.Getenv("ACTIONGUARD_TEST_DSN"))
				if e != nil {
					t.Fatal(e)
				}
				cfg.User = h.role
				cfg.Password = "actionguard_test_only"
				if cfg.Runtime == nil {
					cfg.Runtime = map[string]string{}
				}
				cfg.Runtime[mode] = "1500ms"
				db, e = openConfig(h.ctx, cfg, h.owner.schema)
				if e != nil {
					t.Fatal(e)
				}
				defer db.Close()
			}
			ctx, cancel := context.WithCancel(h.ctx)
			if mode == "context_deadline" {
				cancel()
				ctx, cancel = context.WithTimeout(h.ctx, 1500*time.Millisecond)
			}
			defer cancel()
			b := h.bound(p, "partial", "a", "-1", "", "")
			out := make(chan Result, 1)
			go func() { out <- db.ExecuteAdmissionV2(ctx, b, RetryPolicy{MaxAttempts: 4}) }()
			worker := blockedBy(t, h, block.pid)
			var query, user string
			if e = h.owner.pool.QueryRowContext(h.ctx, "SELECT query,usename FROM pg_stat_activity WHERE pid=$1", worker).Scan(&query, &user); e != nil {
				t.Fatal(e)
			}
			if !strings.Contains(query, "INSERT INTO "+table(h.owner.schema, "calendar")) || user != h.role {
				t.Fatalf("wrong fault target: %s %s", query, user)
			}
			switch mode {
			case "context_cancel":
				cancel()
			case "statement_cancel":
				_, e = h.owner.pool.ExecContext(h.ctx, "SELECT pg_cancel_backend($1)", worker)
			case "terminate_backend":
				_, e = h.owner.pool.ExecContext(h.ctx, "SELECT pg_terminate_backend($1)", worker)
			}
			if e != nil {
				t.Fatal(e)
			}
			r := <-out
			block.release()
			waitBackendGone(t, h, worker)
			switch mode {
			case "context_cancel", "context_deadline":
				requireStatus(t, r, Canceled)
			case "terminate_backend":
				requireStatus(t, r, Infrastructure)
			default:
				requireStatus(t, r, Aborted)
				expected := "57014"
				if mode == "lock_timeout" {
					expected = "55P03"
				}
				if r.SQLState != expected || r.AutomaticRetryEligible || r.BusinessAttempts != 1 {
					t.Fatalf("unsafe failure classification %+v", r)
				}
			}
			if h.value("a") != 8 {
				t.Fatal("private debit escaped rollback")
			}
			h.oracle()
			assertHygiene(t, h)
			faultEvidence(t, map[string]any{"mechanism": "real PostgreSQL backend/cancellation/timeout", "phase": "blocked reservation after private debit", "mode": mode, "backend_pid": worker, "query": query, "result": r, "counter": h.value("a")})
		})
	}
}
func TestPhase2CFenceFailureAndExhaustion(t *testing.T) {
	for _, mode := range []string{"fence_cancel", "retry_exhausted"} {
		t.Run(mode, func(t *testing.T) {
			h := newHarness(t, "16")
			p := h.plan("counter", add())
			h.seed("a", 8)
			tx, e := h.owner.begin(h.ctx)
			if e != nil {
				t.Fatal(e)
			}
			defer rollback(tx)
			pid := backend(t, h.ctx, tx)
			if mode == "fence_cancel" {
				if _, e = h.owner.fence(h.ctx, tx, true); e != nil {
					t.Fatal(e)
				}
			} else {
				if _, e = tx.ExecContext(h.ctx, "UPDATE "+table(h.owner.schema, "credits")+" SET value=value+1 WHERE key_tuple=$1", oracleKey("a")); e != nil {
					t.Fatal(e)
				}
			}
			ctx, cancel := context.WithCancel(h.ctx)
			defer cancel()
			out := make(chan Result, 1)
			b := h.bound(p, "blocked", "a", "-1", "", "")
			go func() { out <- h.runtime.ExecuteAdmissionV2(ctx, b, RetryPolicy{MaxAttempts: 1}) }()
			worker := blockedBy(t, h, pid)
			if mode == "fence_cancel" {
				cancel()
				rollback(tx)
			} else {
				if e = tx.Commit(); e != nil {
					t.Fatal(e)
				}
			}
			r := <-out
			expectedValue := int64(8)
			if mode == "fence_cancel" {
				requireStatus(t, r, Canceled)
			} else {
				requireStatus(t, r, Exhausted)
				expectedValue = 9
				if r.SQLState != "40001" || r.BusinessAttempts != 1 || r.AutomaticRetryEligible {
					t.Fatal(r)
				}
			}
			if h.value("a") != expectedValue {
				t.Fatal("failed attempt affected state")
			}
			assertHygiene(t, h)
			faultEvidence(t, map[string]any{"mode": mode, "result": r, "backend": worker, "counter": expectedValue})
		})
	}
}

// This child is launched only by the process/restart tests below. No arbitrary
// executable, external instance, or unrecognized backend is terminated.
func TestPhase2CProcessWorker(t *testing.T) {
	if os.Getenv("AG2C_WORKER") != "yes" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	schema := os.Getenv("AG2C_SCHEMA")
	source, e := os.ReadFile(os.Getenv("AG2C_SOURCE"))
	if e != nil {
		t.Fatal(e)
	}
	p, di := compiler.Compile(source)
	if len(di) > 0 {
		t.Fatal(di)
	}
	cfg, e := pq.NewConfig(os.Getenv("ACTIONGUARD_TEST_DSN"))
	if e != nil {
		t.Fatal(e)
	}
	cfg.User = os.Getenv("AG2C_ROLE")
	cfg.Password = "actionguard_test_only"
	db, e := openConfig(ctx, cfg, schema)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	plan, e := db.Compile(ctx, p)
	if e != nil {
		t.Fatal(e)
	}
	b, e := plan.Bind(input("a", "-1", "", "", ""), "tenant", "child")
	if e != nil {
		t.Fatal(e)
	}
	fmt.Println("AG2C_READY")
	r := db.ExecuteAdmissionV2(ctx, b, RetryPolicy{MaxAttempts: 4})
	encoded, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Printf("AG2C_RESULT %s\n", encoded)
}
func startWorker(t *testing.T, h *harness, p *Plan) (*exec.Cmd, *bufio.Scanner) {
	t.Helper()
	var source []byte
	if e := h.owner.pool.QueryRowContext(h.ctx, "SELECT source FROM "+qualified(h.owner.schema, "contracts")+" WHERE digest=$1", p.program.Hash()).Scan(&source); e != nil {
		t.Fatal(e)
	}
	path := filepath.Join(t.TempDir(), "source.json")
	if e := os.WriteFile(path, source, 0600); e != nil {
		t.Fatal(e)
	}
	exe, e := os.Executable()
	if e != nil {
		t.Fatal(e)
	}
	cmd := exec.CommandContext(h.ctx, exe, "-test.run=^TestPhase2CProcessWorker$", "-test.v")
	cmd.Env = append(os.Environ(), "AG2C_WORKER=yes", "AG2C_SCHEMA="+h.owner.schema, "AG2C_ROLE="+h.role, "AG2C_SOURCE="+path)
	pipe, e := cmd.StdoutPipe()
	if e != nil {
		t.Fatal(e)
	}
	cmd.Stderr = cmd.Stdout
	if e = cmd.Start(); e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	scanner := bufio.NewScanner(pipe)
	ready := make(chan bool, 1)
	go func() {
		for scanner.Scan() {
			if scanner.Text() == "AG2C_READY" {
				ready <- true
				return
			}
		}
		ready <- false
	}()
	select {
	case ok := <-ready:
		if !ok {
			t.Fatal("worker failed before ready")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("worker startup timed out")
	}
	return cmd, scanner
}
func TestPhase2CExecutorTermination(t *testing.T) {
	h := newHarness(t, "16")
	p := h.plan("process", add(), reserve())
	h.seed("a", 8)
	block, e := prefixBlocker(t, h)
	if e != nil {
		t.Fatal(e)
	}
	defer block.release()
	cmd, _ := startWorker(t, h, p)
	worker := blockedBy(t, h, block.pid)
	if e = cmd.Process.Kill(); e != nil {
		t.Fatal(e)
	}
	if e = cmd.Wait(); e == nil {
		t.Fatal("worker unexpectedly exited normally")
	}
	block.release()
	waitBackendGone(t, h, worker)
	if h.value("a") != 8 {
		t.Fatal("terminated executor committed a prefix")
	}
	b := h.bound(p, "child", "a", "-1", "", "")
	requireStatus(t, h.run(b), Committed)
	if h.value("a") != 7 {
		t.Fatal("original identity did not recover")
	}
	assertHygiene(t, h)
	faultEvidence(t, map[string]any{"mechanism": "real child process kill", "pid": cmd.Process.Pid, "backend": worker, "counter_after_recovery": 7})
}
func TestPhase2CGoroutineHygiene(t *testing.T) {
	h := newHarness(t, "16")
	p := h.plan("hygiene", add())
	h.seed("a", 8)
	before := runtime.NumGoroutine()
	for i := 0; i < 32; i++ {
		ctx, cancel := context.WithCancel(h.ctx)
		cancel()
		r := h.runtime.ExecuteAdmissionV2(ctx, h.bound(p, fmt.Sprintf("cancel_%d", i), "a", "-1", "", ""), RetryPolicy{MaxAttempts: 1})
		requireStatus(t, r, Canceled)
	}
	assertHygiene(t, h)
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		after := runtime.NumGoroutine()
		if after <= before+4 {
			faultEvidence(t, map[string]any{"before": before, "after": after, "allowed_background_variation": 4, "iterations": 32})
			return
		}
		select {
		case <-deadline.C:
			t.Fatalf("goroutine growth before=%d after=%d", before, after)
		case <-ticker.C:
		}
	}
}
