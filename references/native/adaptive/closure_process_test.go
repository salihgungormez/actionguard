//go:build postgres

package adaptive

import (
	"actionguard.dev/actionguard/compiler"
	"actionguard.dev/actionguard/postgres"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

type closureChildResult struct {
	PID      int
	Outcomes []Outcome
	Snapshot Snapshot
	Config   Config
}

func TestAdaptiveClosureChild(t *testing.T) {
	if os.Getenv("AG_ADAPTIVE_CHILD") != "1" {
		t.Fatal("owned child entrypoint requires explicit parent environment")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	db, err := postgres.Open(ctx, os.Getenv("AG_ADAPTIVE_CHILD_DSN"), os.Getenv("AG_ADAPTIVE_CHILD_SCHEMA"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	raw, err := base64.StdEncoding.DecodeString(os.Getenv("AG_ADAPTIVE_CHILD_SOURCE"))
	if err != nil {
		t.Fatal(err)
	}
	p, di := compiler.Compile(raw)
	if len(di) > 0 {
		t.Fatal(di)
	}
	plan, err := db.Compile(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	c := testConfig()
	c.Admission = postgres.AdmissionProtocol(os.Getenv("AG_ADAPTIVE_CHILD_ADMISSION"))
	c.Workers = 4
	c.Policy = Indexed
	e, err := New(db, c)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	dir := os.Getenv("AG_ADAPTIVE_CHILD_DIR")
	if dir == "" {
		t.Fatal("owned result directory")
	}
	if err = os.WriteFile(filepath.Join(dir, "ready"), []byte("ready"), 0600); err != nil {
		t.Fatal(err)
	}
	waitNative(t, ctx, func() bool { _, err := os.Stat(filepath.Join(dir, "release")); return err == nil })
	n := 8
	if os.Getenv("AG_ADAPTIVE_CHILD_MODE") == "kill" {
		n = 1
	}
	hs := []*Handle{}
	for i := 0; i < n; i++ {
		key := fmt.Sprint("cp_child_", i)
		if n == 1 {
			key = "killed"
		}
		prep, err := Prepare(plan, p, payload("artist", "-1", 0, 1), "tenant", key)
		if err != nil {
			t.Fatal(err)
		}
		hs = append(hs, nativeSubmit(t, ctx, e, prep))
	}
	oslice := []Outcome{}
	for _, h := range hs {
		oslice = append(oslice, nativeOutcome(t, ctx, h))
	}
	if n == 1 {
		t.Fatal("owned child unexpectedly passed its blocked operation before kill")
	}
	if err = e.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	r := closureChildResult{os.Getpid(), oslice, e.Snapshot(), c}
	b, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(dir, "result.json"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.Write(b)
	ce := f.Close()
	if err != nil || ce != nil {
		t.Fatal(err, ce)
	}
}

type ownedAdaptiveChild struct {
	cmd      *exec.Cmd
	done     chan error
	finished bool
	dir      string
	log      *os.File
}

func startAdaptiveChild(t *testing.T, h *pgFixture, a postgres.AdmissionProtocol, mode string) *ownedAdaptiveChild {
	t.Helper()
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	logPath := filepath.Join(os.Getenv("ACTIONGUARD_HISTORY_DIR"), fmt.Sprintf("%s-%s-child.log", a, mode))
	log, err := os.OpenFile(logPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(bin, "-test.run=^TestAdaptiveClosureChild$", "-test.count=1", "-test.timeout=45s", "-test.v")
	cmd.Env = append(os.Environ(), "AG_ADAPTIVE_CHILD=1", "AG_ADAPTIVE_CHILD_DSN="+h.runtimeDSN, "AG_ADAPTIVE_CHILD_SCHEMA="+h.schema, "AG_ADAPTIVE_CHILD_SOURCE="+base64.StdEncoding.EncodeToString(h.source), "AG_ADAPTIVE_CHILD_ADMISSION="+string(a), "AG_ADAPTIVE_CHILD_DIR="+dir, "AG_ADAPTIVE_CHILD_MODE="+mode)
	cmd.Stdout = log
	cmd.Stderr = log
	if err = cmd.Start(); err != nil {
		log.Close()
		t.Fatal(err)
	}
	c := &ownedAdaptiveChild{cmd: cmd, done: make(chan error, 1), dir: dir, log: log}
	go func() { c.done <- cmd.Wait() }()
	t.Cleanup(func() {
		if !c.finished {
			_ = cmd.Process.Kill()
			<-c.done
		}
		log.Close()
	})
	waitNative(t, h.ctx, func() bool {
		select {
		case err := <-c.done:
			c.finished = true
			t.Fatal("owned child exited before ready", err)
		default:
		}
		_, err := os.Stat(filepath.Join(dir, "ready"))
		return err == nil
	})
	if err = os.WriteFile(filepath.Join(dir, "release"), []byte("release"), 0600); err != nil {
		t.Fatal(err)
	}
	return c
}
func TestAdaptiveClosureProcesses(t *testing.T) {
	for _, a := range []postgres.AdmissionProtocol{postgres.AdmissionV1, postgres.AdmissionV2} {
		for _, mode := range []string{"contention", "kill"} {
			t.Run(string(a)+"/"+mode, func(t *testing.T) {
				h := pgHarness(t)
				plan, p := h.plan(t, true)
				if err := h.owner.SeedCounter(h.ctx, "credits", "tenant", []string{"artist"}, 50); err != nil {
					t.Fatal(err)
				}
				prep := nativePreparedMixed(t, h, plan, p, "cp_parent_0")
				guard, _ := holdReservationGate(t, h, prep)
				child := startAdaptiveChild(t, h, a, mode)
				c := testConfig()
				c.Admission = a
				c.Policy = Indexed
				c.Workers = 4
				if mode == "kill" {
					blockedNativeCount(t, h, 1)
					if err := child.cmd.Process.Kill(); err != nil {
						t.Fatal(err)
					}
					err := <-child.done
					child.finished = true
					if err == nil {
						t.Fatal("owned process did not terminate")
					}
					if err = guard.Rollback(); err != nil {
						t.Fatal(err)
					}
					b := nativePreparedMixed(t, h, plan, p, "killed")
					r := h.run.Reconcile(h.ctx, "tenant", "killed", b.bound.Fingerprint())
					if r.Status != postgres.Unknown {
						t.Fatal("killed precommit was acknowledged", r)
					}
					if h.value(t, "tenant", "artist") != 50 {
						t.Fatal("killed child mutation")
					}
					assertRows(t, h, 0, 0, 1)
					assertReceipt(t, h, b, "tenant", "killed", "accepted")
					e := nativeEngine(t, h, c)
					resumed := nativeOutcome(t, h.ctx, nativeSubmit(t, h.ctx, e, b))
					if resumed.Result == nil || resumed.Result.Status != postgres.Committed || h.value(t, "tenant", "artist") != 49 {
						t.Fatal("explicit child identity recovery", resumed)
					}
					assertRows(t, h, 1, 1, 0)
					evidence(t, map[string]any{"mode": mode, "admission": a, "child_pid": child.cmd.Process.Pid, "child_exit": child.cmd.ProcessState.ExitCode(), "reconciliation": r, "resumed": resumed, "rows": captureRows(t, h)})
				} else {
					e := nativeEngine(t, h, c)
					hs := []*Handle{}
					for i := 0; i < 8; i++ {
						b := nativePreparedMixed(t, h, plan, p, fmt.Sprint("cp_parent_", i))
						hs = append(hs, nativeSubmit(t, h.ctx, e, b))
					}
					blocked := blockedNativeCount(t, h, 2)
					if err := guard.Rollback(); err != nil {
						t.Fatal(err)
					}
					outcomes := []Outcome{}
					for _, x := range hs {
						outcomes = append(outcomes, nativeOutcome(t, h.ctx, x))
					}
					select {
					case err := <-child.done:
						child.finished = true
						if err != nil {
							t.Fatal("owned child failed", err)
						}
					case <-h.ctx.Done():
						t.Fatal(h.ctx.Err())
					}
					raw, err := os.ReadFile(filepath.Join(child.dir, "result.json"))
					if err != nil {
						t.Fatal(err)
					}
					var result closureChildResult
					if err = json.Unmarshal(raw, &result); err != nil {
						t.Fatal(err)
					}
					if result.PID != child.cmd.Process.Pid || result.PID == os.Getpid() || len(result.Outcomes) != 8 {
						t.Fatal("OS process identity", result)
					}
					all := append(append([]Outcome{}, outcomes...), result.Outcomes...)
					commits, rejects := 0, 0
					for i, o := range all {
						if o.Result == nil {
							t.Fatal(o)
						}
						want := ""
						switch o.Result.Status {
						case postgres.Committed:
							commits++
							want = "committed"
						case postgres.Rejected:
							if o.Result.SQLState != "23P01" {
								t.Fatal(o)
							}
							rejects++
							want = "accepted"
						default:
							t.Fatal(o)
						}
						key := fmt.Sprint("cp_parent_", i)
						if i >= 8 {
							key = fmt.Sprint("cp_child_", i-8)
						}
						b := nativePreparedMixed(t, h, plan, p, key)
						assertReceipt(t, h, b, "tenant", key, want)
					}
					if commits != 1 || rejects != 15 || h.value(t, "tenant", "artist") != 49 {
						t.Fatal(commits, rejects)
					}
					assertRows(t, h, 1, 1, 15)
					evidence(t, map[string]any{"mode": mode, "admission": a, "parent_pid": os.Getpid(), "child": result, "parent_outcomes": outcomes, "native_blocked_connections": blocked, "rows": captureRows(t, h)})
				}
			})
		}
	}
}

func nativePreparedMixed(t *testing.T, h *pgFixture, plan *postgres.Plan, p *compiler.Program, key string) *Prepared {
	t.Helper()
	b, err := Prepare(plan, p, payload("artist", "-1", 0, 1), "tenant", key)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
