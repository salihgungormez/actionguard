//go:build postgres

package core

import (
	"actionguard.dev/actionguard/postgres"
	"actionguard.dev/experimental-core/intent"
	"actionguard.dev/experimental-core/internal/testdb"
	"context"
	"encoding/base64"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestCoreRecoveryChild(t *testing.T) {
	if os.Getenv("AG_CORE_CHILD") != "1" {
		t.Fatal("owned parent required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	s, e := intent.New(os.Getenv("AG_CORE_INTENTS"), 16)
	if e != nil {
		t.Fatal(e)
	}
	cfg := Config{DSN: os.Getenv("AG_CORE_DSN"), Schema: os.Getenv("AG_CORE_SCHEMA"), Admission: postgres.AdmissionProtocol(os.Getenv("AG_CORE_ADMISSION")), Policy: Direct, Workers: 4, Capacity: 16, Retry: postgres.RetryPolicy{MaxAttempts: 20, Backoff: time.Millisecond}, Store: s}
	h, e := Open(ctx, cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer closeCore(t, h)
	if os.Getenv("AG_CORE_MODE") == "observe" {
		saved, _, e := s.Page("", 16)
		if e != nil || len(saved) != 1 {
			t.Fatal(saved, e)
		}
		o, e := h.Observe(ctx, saved[0].Tenant, saved[0].Key, saved[0].Fingerprint)
		if e != nil || o.Status != postgres.Replayed {
			t.Fatal(o, e)
		}
		raw, _ := json.Marshal(map[string]any{"pid": os.Getpid(), "observation": o})
		if e = os.WriteFile(os.Getenv("AG_CORE_RESULT"), raw, 0600); e != nil {
			t.Fatal(e)
		}
		return
	}
	source, e := base64.StdEncoding.DecodeString(os.Getenv("AG_CORE_SOURCE"))
	if e != nil {
		t.Fatal(e)
	}
	digest, e := h.Compile(ctx, source)
	if e != nil {
		t.Fatal(e)
	}
	r, e := h.Bind(ctx, digest, []byte(`{"account":"a","amount":"1"}`), "tenant", "process_lost")
	if e != nil {
		t.Fatal(e)
	}
	if _, e = h.Execute(ctx, r); e != nil {
		t.Fatal(e)
	}
	t.Fatal("owned child should remain blocked until killed")
}
func TestCoreProcessRecovery(t *testing.T) {
	for _, ad := range []postgres.AdmissionProtocol{postgres.AdmissionV1, postgres.AdmissionV2} {
		t.Run(string(ad), func(t *testing.T) {
			f := testdb.New(t)
			if e := f.Owner.SeedCounter(f.Ctx, "credits", "tenant", []string{"a"}, 5); e != nil {
				t.Fatal(e)
			}
			root := filepath.Join(t.TempDir(), "intents")
			s, e := intent.New(root, 16)
			if e != nil {
				t.Fatal(e)
			}
			guard, e := f.SQL.BeginTx(f.Ctx, nil)
			if e != nil {
				t.Fatal(e)
			}
			defer guard.Rollback()
			if _, e = guard.ExecContext(f.Ctx, "SELECT value FROM "+f.Tab("r_credits")+" WHERE tenant_id='tenant' FOR UPDATE"); e != nil {
				t.Fatal(e)
			}
			bin, e := os.Executable()
			if e != nil {
				t.Fatal(e)
			}
			spawn := func(mode string) (*exec.Cmd, chan error, *os.File) {
				log, e := os.OpenFile(filepath.Join(os.Getenv("ACTIONGUARD_HISTORY_DIR"), string(ad)+"-"+mode+"-child.log"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
				if e != nil {
					t.Fatal(e)
				}
				cmd := exec.Command(bin, "-test.run=^TestCoreRecoveryChild$", "-test.count=1", "-test.timeout=45s", "-test.v")
				cmd.Env = append(os.Environ(), "AG_CORE_CHILD=1", "AG_CORE_DSN="+f.DSN, "AG_CORE_SCHEMA="+f.Schema, "AG_CORE_ADMISSION="+string(ad), "AG_CORE_SOURCE="+base64.StdEncoding.EncodeToString(f.Counter), "AG_CORE_INTENTS="+root, "AG_CORE_MODE="+mode, "AG_CORE_RESULT="+filepath.Join(filepath.Dir(root), "child-observed.json"))
				cmd.Stdout = log
				cmd.Stderr = log
				if e = cmd.Start(); e != nil {
					t.Fatal(e)
				}
				done := make(chan error, 1)
				go func() { done <- cmd.Wait() }()
				return cmd, done, log
			}
			child, done, log := spawn("execute")
			finished := false
			t.Cleanup(func() {
				if !finished {
					child.Process.Kill()
					<-done
				}
				log.Close()
			})
			deadline := time.NewTimer(10 * time.Second)
			defer deadline.Stop()
			tick := time.NewTicker(5 * time.Millisecond)
			defer tick.Stop()
			worker := 0
		loop:
			for {
				select {
				case e := <-done:
					finished = true
					t.Fatal("child exited before native barrier", e)
				case <-deadline.C:
					t.Fatal("native process barrier timeout")
				case <-tick.C:
					var n int
					e = f.SQL.QueryRowContext(f.Ctx, "SELECT coalesce(max(pid),0) FROM pg_stat_activity WHERE usename=$1 AND cardinality(pg_blocking_pids(pid))>0 AND query LIKE '%r_credits%'", f.Role).Scan(&n)
					if e != nil {
						t.Fatal(e)
					}
					if n > 0 {
						worker = n
						break loop
					}
				}
			}
			if e = child.Process.Kill(); e != nil {
				t.Fatal(e)
			}
			if e = <-done; e == nil {
				t.Fatal("owned process termination did not occur")
			}
			finished = true
			if e = guard.Rollback(); e != nil {
				t.Fatal(e)
			}
			h, e := Open(f.Ctx, nativeConfig(f, ad, Direct, s))
			if e != nil {
				t.Fatal(e)
			}
			defer closeCore(t, h)
			saved, _, e := s.Page("", 16)
			if e != nil || len(saved) != 1 {
				t.Fatal("durable intention discovery", saved, e)
			}
			o, e := h.Observe(f.Ctx, saved[0].Tenant, saved[0].Key, saved[0].Fingerprint)
			if e != nil || o.Status != postgres.Unknown || f.Value(t, "tenant") != 5 {
				t.Fatal("lost client was falsely resolved", o, e)
			}
			before := f.Rows(t)
			if _, e = h.Compile(f.Ctx, f.Counter); e != nil {
				t.Fatal(e)
			}
			r, e := h.BindIntention(f.Ctx, saved[0])
			if e != nil {
				t.Fatal(e)
			}
			resumed, e := h.Execute(f.Ctx, r)
			if e != nil || resumed.Status != postgres.Committed || f.Value(t, "tenant") != 4 {
				t.Fatal(resumed, e)
			}
			// A fresh independent OS process only observes; it cannot replay business work.
			observer, observed, obslog := spawn("observe")
			observeDone := false
			t.Cleanup(func() {
				if !observeDone {
					observer.Process.Kill()
					<-observed
				}
				obslog.Close()
			})
			select {
			case e := <-observed:
				observeDone = true
				if e != nil {
					t.Fatal("cross process observer", e)
				}
			case <-f.Ctx.Done():
				t.Fatal(f.Ctx.Err())
			}
			raw, e := os.ReadFile(filepath.Join(filepath.Dir(root), "child-observed.json"))
			if e != nil {
				t.Fatal(e)
			}
			var obs struct {
				PID         int             `json:"pid"`
				Observation postgres.Result `json:"observation"`
			}
			if json.Unmarshal(raw, &obs) != nil || obs.PID == os.Getpid() || obs.PID == child.Process.Pid || obs.Observation.Status != postgres.Replayed {
				t.Fatal("cross process identity", string(raw))
			}
			testdb.Evidence(t, map[string]any{"admission": ad, "killed_pid": child.Process.Pid, "exit": child.ProcessState.ExitCode(), "blocked_backend": worker, "discovered": saved, "observation": o, "before_resume": before, "resumed": resumed, "observer": obs, "rows": f.Rows(t)})
		})
	}
}
