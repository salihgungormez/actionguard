//go:build postgres

package scheduler

import (
	"actionguard.dev/actionguard/compiler"
	"actionguard.dev/actionguard/postgres"
	"encoding/base64"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
)

// Only the owned child test process is killed; no PostgreSQL instance restarts.
func TestSchedulerProcessHelper(t *testing.T) {
	if os.Getenv("ACTIONGUARD_SCHEDULER_CHILD") != "1" {
		return
	}
	ctx := testctx(t)
	db, e := postgres.Open(ctx, os.Getenv("ACTIONGUARD_SCHEDULER_CHILD_DSN"), os.Getenv("ACTIONGUARD_SCHEDULER_CHILD_SCHEMA"))
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	raw, e := base64.StdEncoding.DecodeString(os.Getenv("ACTIONGUARD_SCHEDULER_CHILD_SOURCE"))
	if e != nil {
		t.Fatal(e)
	}
	program, di := compiler.Compile(raw)
	if len(di) > 0 {
		t.Fatal(di)
	}
	plan, e := db.Compile(ctx, program)
	if e != nil {
		t.Fatal(e)
	}
	p, e := Prepare(plan, program, payload("a", "-1", 0, 1), "tenant", "killed")
	if e != nil {
		t.Fatal(e)
	}
	c := config()
	c.Protocol = Protocol(os.Getenv("ACTIONGUARD_SCHEDULER_CHILD_PROTOCOL"))
	s, e := New(db, c)
	if e != nil {
		t.Fatal(e)
	}
	defer shutdown(t, s)
	wait(t, ctx, submit(t, s, ctx, p))
	t.Fatal("child should have remained behind owned SQL lock until killed")
}
func TestSchedulerPostgresProcessTermination(t *testing.T) {
	for _, protocol := range []Protocol{V1, V2} {
		t.Run(string(protocol), func(t *testing.T) {
			h := pgHarness(t)
			plan, program := h.plan(t, false)
			if e := h.owner.SeedCounter(h.ctx, "credits", "tenant", []string{"a"}, 50); e != nil {
				t.Fatal(e)
			}
			guard, e := h.sql.BeginTx(h.ctx, nil)
			if e != nil {
				t.Fatal(e)
			}
			defer guard.Rollback()
			var v int
			if e = guard.QueryRowContext(h.ctx, "SELECT value FROM "+h.tab("r_credits")+" WHERE tenant_id='tenant' AND key_tuple=$1 FOR UPDATE", sqlKey("a")).Scan(&v); e != nil {
				t.Fatal(e)
			}
			bin, e := os.Executable()
			if e != nil {
				t.Fatal(e)
			}
			dir := os.Getenv("ACTIONGUARD_HISTORY_DIR")
			if dir == "" {
				dir = t.TempDir()
			} else if e = os.MkdirAll(dir, 0700); e != nil {
				t.Fatal(e)
			}
			logPath := filepath.Join(dir, "owned-child-"+string(protocol)+".log")
			log, e := os.OpenFile(logPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
			if e != nil {
				t.Fatal(e)
			}
			defer log.Close()
			cmd := exec.Command(bin, "-test.run=^TestSchedulerProcessHelper$", "-test.timeout=45s")
			cmd.Env = append(os.Environ(), "ACTIONGUARD_SCHEDULER_CHILD=1", "ACTIONGUARD_SCHEDULER_CHILD_DSN="+h.runtimeDSN, "ACTIONGUARD_SCHEDULER_CHILD_SCHEMA="+h.schema, "ACTIONGUARD_SCHEDULER_CHILD_SOURCE="+base64.StdEncoding.EncodeToString(h.source), "ACTIONGUARD_SCHEDULER_CHILD_PROTOCOL="+string(protocol))
			cmd.Stdout = log
			cmd.Stderr = log
			if e = cmd.Start(); e != nil {
				t.Fatal(e)
			}
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			finished := false
			t.Cleanup(func() {
				if !finished {
					_ = cmd.Process.Kill()
					<-done
				}
			})
			// Database lock observation is the barrier, not a timing sleep or stdout marker.
			pid := 0
			for pid == 0 {
				select {
				case e := <-done:
					finished = true
					t.Fatal("owned child exited before barrier", e)
				default:
				}
				if e = h.ctx.Err(); e != nil {
					t.Fatal(e)
				}
				e = h.sql.QueryRowContext(h.ctx, "SELECT coalesce(max(pid),0) FROM pg_stat_activity WHERE usename=$1 AND cardinality(pg_blocking_pids(pid))>0 AND query LIKE '%r_credits%'", h.role).Scan(&pid)
				if e != nil {
					t.Fatal(e)
				}
				runtime.Gosched()
			}
			if e = cmd.Process.Kill(); e != nil {
				t.Fatal(e)
			}
			e = <-done
			finished = true
			if e == nil {
				t.Fatal("owned process kill did not fail exit")
			}
			if e = guard.Rollback(); e != nil {
				t.Fatal(e)
			}
			if h.value(t, "tenant", "a") != 50 {
				t.Fatal("uncommitted child effect")
			}
			var st string
			if e = h.sql.QueryRowContext(h.ctx, "SELECT status FROM "+h.tab("requests")+" WHERE tenant_id='tenant' AND request_key='killed'").Scan(&st); e != nil || st != "accepted" {
				t.Fatal("durable admission", st, e)
			}
			p, e := Prepare(plan, program, payload("a", "-1", 0, 1), "tenant", "killed")
			if e != nil {
				t.Fatal(e)
			}
			if r := h.run.Reconcile(h.ctx, "tenant", "killed", p.bound.Fingerprint()); r.Status != postgres.Unknown {
				t.Fatal(r)
			}
			c := config()
			c.Protocol = protocol
			s, e := New(h.run, c)
			if e != nil {
				t.Fatal(e)
			}
			defer shutdown(t, s)
			o := wait(t, h.ctx, submit(t, s, h.ctx, p))
			if o.Result.Status != postgres.Committed || h.value(t, "tenant", "a") != 49 {
				t.Fatal("same identity recovery", o)
			}
			evidence(t, map[string]any{"protocol": protocol, "owned_child_pid": cmd.Process.Pid, "blocked_backend_pid": pid, "child_exit_code": cmd.ProcessState.ExitCode(), "request_status_after_kill": st, "before_resume": 50, "after_resume": 49, "resumed": o, "log": fmt.Sprint(logPath), "oracle": "PASS"})
		})
	}
}
