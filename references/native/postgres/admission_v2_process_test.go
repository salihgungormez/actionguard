//go:build postgres

package postgres

import (
	"actionguard.dev/actionguard/compiler"
	"context"
	"database/sql"
	"encoding/binary"
	"github.com/lib/pq"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

type admissionHoldConn struct {
	net.Conn
	marker string
	held   bool
}

func (c *admissionHoldConn) Write(b []byte) (int, error) {
	if !c.held && len(b) >= 6 && b[0] == 'Q' && int(binary.BigEndian.Uint32(b[1:5])) == len(b)-1 && string(b[5:]) == "COMMIT\x00" {
		c.held = true
		if e := os.WriteFile(c.marker, []byte("admission COMMIT not sent"), 0600); e != nil {
			return 0, e
		}
		// Test-only owned child: parent kills the process at this precise boundary.
		// No production hook or fabricated SQL/receipt is involved.
		select {}
	}
	return c.Conn.Write(b)
}

type admissionHoldDialer struct{ marker string }

func (d admissionHoldDialer) Dial(n, a string) (net.Conn, error) {
	return d.DialContext(context.Background(), n, a)
}
func (d admissionHoldDialer) DialTimeout(n, a string, v time.Duration) (net.Conn, error) {
	ctx, c := context.WithTimeout(context.Background(), v)
	defer c()
	return d.DialContext(ctx, n, a)
}
func (d admissionHoldDialer) DialContext(ctx context.Context, n, a string) (net.Conn, error) {
	c, e := (boundedDialer{}).DialContext(ctx, n, a)
	if e != nil {
		return nil, e
	}
	return &admissionHoldConn{Conn: c, marker: d.marker}, nil
}
func TestAdmissionV2ProcessHelper(t *testing.T) {
	if os.Getenv("AGV2_WORKER") != "yes" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	raw, e := os.ReadFile(os.Getenv("AGV2_SOURCE"))
	if e != nil {
		t.Fatal(e)
	}
	program, di := compiler.Compile(raw)
	if len(di) > 0 {
		t.Fatal(di)
	}
	cfg, e := pq.NewConfig(os.Getenv("ACTIONGUARD_TEST_DSN"))
	if e != nil {
		t.Fatal(e)
	}
	cfg.User = os.Getenv("AGV2_ROLE")
	cfg.Password = "actionguard_test_only"
	regular, e := openConfig(ctx, cfg, os.Getenv("AGV2_SCHEMA"))
	if e != nil {
		t.Fatal(e)
	}
	defer regular.Close()
	plan, e := regular.Compile(ctx, program)
	if e != nil {
		t.Fatal(e)
	}
	b, e := plan.Bind(input("a", "-1", "", "", ""), "tenant", "admission_process")
	if e != nil {
		t.Fatal(e)
	}
	cfg.Runtime = map[string]string{"search_path": "pg_catalog,pg_temp", "timezone": "UTC", "synchronous_commit": "on"}
	connector, e := pq.NewConnectorConfig(cfg)
	if e != nil {
		t.Fatal(e)
	}
	connector.Dialer(admissionHoldDialer{os.Getenv("AGV2_MARKER")})
	pool := sql.OpenDB(connector)
	defer pool.Close()
	db := &DB{pool: pool, schema: regular.schema}
	r := db.ExecuteAdmissionV2(ctx, b, RetryPolicy{MaxAttempts: 20})
	t.Fatalf("parent failed to terminate held worker: %+v", r)
}
func TestAdmissionV2AdmissionProcessTermination(t *testing.T) {
	h := newHarness(t, "100")
	p := h.plan("admission_process", add())
	h.seed("a", 50)
	dir := t.TempDir()
	path := filepath.Join(dir, "source.json")
	marker := filepath.Join(dir, "ready")
	var source []byte
	if e := h.owner.pool.QueryRowContext(h.ctx, "SELECT source FROM "+qualified(h.owner.schema, "contracts")+" WHERE digest=$1", p.program.Hash()).Scan(&source); e != nil {
		t.Fatal(e)
	}
	if e := os.WriteFile(path, source, 0600); e != nil {
		t.Fatal(e)
	}
	executable, e := os.Executable()
	if e != nil {
		t.Fatal(e)
	}
	file, e := os.Create(filepath.Join(dir, "worker.log"))
	if e != nil {
		t.Fatal(e)
	}
	defer file.Close()
	cmd := exec.CommandContext(h.ctx, executable, "-test.v", "-test.run=^TestAdmissionV2ProcessHelper$")
	cmd.Env = append(os.Environ(), "AGV2_WORKER=yes", "AGV2_SOURCE="+path, "AGV2_MARKER="+marker, "AGV2_ROLE="+h.role, "AGV2_SCHEMA="+h.owner.schema)
	cmd.Stdout = file
	cmd.Stderr = file
	if e = cmd.Start(); e != nil {
		t.Fatal(e)
	}
	waited := false
	defer func() {
		if !waited {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
		// Retain child output on failure too; TempDir cleanup must not erase
		// the only explanation for a startup/boundary timeout.
		raw, _ := os.ReadFile(filepath.Join(dir, "worker.log"))
		exit := "no process state"
		if cmd.ProcessState != nil {
			exit = cmd.ProcessState.String()
		}
		admissionEvidence(t, map[string]any{"scenario": "admission_worker_raw", "worker_log": string(raw), "exit": exit, "test_failed": t.Failed()})
	}()
	ctx, cancel := context.WithTimeout(h.ctx, 10*time.Second)
	defer cancel()
	if e = waitLifecycleFile(ctx, marker); e != nil {
		t.Fatal(e)
	}
	if e = cmd.Process.Kill(); e != nil {
		t.Fatal(e)
	}
	e = cmd.Wait()
	waited = true
	if e == nil {
		t.Fatal("terminated child unexpectedly succeeded")
	}
	var count int
	if e = h.owner.pool.QueryRowContext(h.ctx, "SELECT count(*) FROM "+qualified(h.owner.schema, "requests")+" WHERE request_key='admission_process'").Scan(&count); e != nil || count != 0 || h.value("a") != 50 {
		t.Fatal("uncommitted admission leaked", count, e)
	}
	b := h.bound(p, "admission_process", "a", "-1", "", "")
	requireStatus(t, h.runtime.Reconcile(h.ctx, b.tenant, b.key, b.Fingerprint()), Unknown)
	resumed := h.runtime.ExecuteAdmissionV2(h.ctx, b, RetryPolicy{MaxAttempts: 20})
	requireStatus(t, resumed, Committed)
	if h.value("a") != 49 {
		t.Fatal("recovery duplicated or lost effect")
	}
	requireStatus(t, h.runtime.Execute(h.ctx, b, RetryPolicy{MaxAttempts: 20}), Replayed)
	h.oracle()
	log, _ := os.ReadFile(filepath.Join(dir, "worker.log"))
	admissionEvidence(t, map[string]any{"scenario": "admission_process_killed_before_commit_send", "exit": cmd.ProcessState.String(), "worker_log": string(log), "rows_after_crash": count, "resumed": resumed, "final_counter": h.value("a"), "oracle": "PASS"})
}
