//go:build postgres

package indexed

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
	"strconv"
	"testing"
	"time"
)

func TestCompositionPeerHelper(t *testing.T) {
	if os.Getenv("AG_COMPOSE_PEER") != "yes" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db, e := postgres.Open(ctx, os.Getenv("AG_COMPOSE_DSN"), os.Getenv("AG_COMPOSE_SCHEMA"))
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	raw, e := base64.StdEncoding.DecodeString(os.Getenv("AG_COMPOSE_SOURCE"))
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
	p, e := Prepare(plan, program, compositionInput("1"), "tenant", os.Getenv("AG_COMPOSE_KEY"))
	if e != nil {
		t.Fatal(e)
	}
	c := config()
	c.Protocol = Protocol(os.Getenv("AG_COMPOSE_ADMISSION"))
	c.Strategy = Strategy(os.Getenv("AG_COMPOSE_POLICY"))
	c.Policy = postgres.RetryPolicy{MaxAttempts: 20, Backoff: time.Millisecond}
	s, e := NewWithExecutor(db, c, postgres.PrelockV1Locking)
	if e != nil {
		t.Fatal(e)
	}
	o := wait(t, ctx, submit(t, s, ctx, p))
	shutdown(t, s)
	if o.Result == nil || (o.Result.Status != postgres.Committed && o.Result.Status != postgres.Rejected) {
		t.Fatal(o)
	}
	encoded, e := json.Marshal(o)
	if e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(os.Getenv("AG_COMPOSE_RESULT"), encoded, 0600); e != nil {
		t.Fatal(e)
	}
}
func TestCompositionCrossProcess(t *testing.T) {
	for _, a := range []Protocol{V1, V2} {
		t.Run(string(a), func(t *testing.T) {
			h := pgHarness(t)
			plan, program := compositionPlan(t, h)
			p, e := Prepare(plan, program, compositionInput("1"), "tenant", "unused_parent")
			if e != nil {
				t.Fatal(e)
			}
			raw, e := postgres.ExplainResourcePrelockV1(p.bound)
			if e != nil {
				t.Fatal(e)
			}
			var ex struct {
				IDs []string `json:"signed_gate_ids"`
			}
			if e = json.Unmarshal(raw, &ex); e != nil || len(ex.IDs) != 1 {
				t.Fatal(string(raw), e)
			}
			id, e := strconv.ParseInt(ex.IDs[0], 10, 64)
			if e != nil {
				t.Fatal(e)
			}
			guard, e := h.sql.BeginTx(h.ctx, nil)
			if e != nil {
				t.Fatal(e)
			}
			defer guard.Rollback()
			var holder int
			if e = guard.QueryRowContext(h.ctx, "SELECT pg_backend_pid()").Scan(&holder); e != nil {
				t.Fatal(e)
			}
			if _, e = guard.ExecContext(h.ctx, "SELECT pg_catalog.pg_advisory_xact_lock($1::bigint)", id); e != nil {
				t.Fatal(e)
			}
			dir := t.TempDir()
			if v := os.Getenv("ACTIONGUARD_HISTORY_DIR"); v != "" {
				dir = filepath.Join(v, "peers-"+string(a))
				if e = os.MkdirAll(dir, 0700); e != nil {
					t.Fatal(e)
				}
			}
			bin, e := os.Executable()
			if e != nil {
				t.Fatal(e)
			}
			commands := []*exec.Cmd{}
			results := []string{}
			logs := []*os.File{}
			defer func() {
				for _, c := range commands {
					if c.ProcessState == nil {
						_ = c.Process.Kill()
						_ = c.Wait()
					}
				}
				for _, f := range logs {
					f.Close()
				}
			}()
			for i, policy := range []Strategy{Pairwise, Indexed} {
				result := filepath.Join(dir, fmt.Sprintf("result-%d.json", i))
				results = append(results, result)
				log, e := os.OpenFile(filepath.Join(dir, fmt.Sprintf("child-%d.log", i)), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
				if e != nil {
					t.Fatal(e)
				}
				logs = append(logs, log)
				c := exec.CommandContext(h.ctx, bin, "-test.run=^TestCompositionPeerHelper$", "-test.timeout=40s", "-test.v")
				c.Env = append(os.Environ(), "AG_COMPOSE_PEER=yes", "AG_COMPOSE_DSN="+h.runtimeDSN, "AG_COMPOSE_SCHEMA="+h.schema, "AG_COMPOSE_SOURCE="+base64.StdEncoding.EncodeToString(h.source), "AG_COMPOSE_KEY="+fmt.Sprint("peer_", i), "AG_COMPOSE_ADMISSION="+string(a), "AG_COMPOSE_POLICY="+string(policy), "AG_COMPOSE_RESULT="+result)
				c.Stdout = log
				c.Stderr = log
				if e = c.Start(); e != nil {
					t.Fatal(e)
				}
				commands = append(commands, c)
			}
			ctx, cancel := context.WithTimeout(h.ctx, 5*time.Second)
			defer cancel()
			ticker := time.NewTicker(5 * time.Millisecond)
			defer ticker.Stop()
			for {
				var n int
				if e = h.sql.QueryRowContext(ctx, "SELECT count(*) FROM pg_stat_activity WHERE usename=$1 AND $2=ANY(pg_blocking_pids(pid)) AND query LIKE '%pg_advisory_xact_lock%'", h.role, holder).Scan(&n); e != nil {
					t.Fatal(e)
				}
				if n == 2 {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal("two owned child native waits not observed")
				case <-ticker.C:
				}
			}
			if e = guard.Rollback(); e != nil {
				t.Fatal(e)
			}
			out := []Outcome{}
			commits, rejected := 0, 0
			for i, c := range commands {
				if e = c.Wait(); e != nil {
					t.Fatal("owned child", e)
				}
				data, e := os.ReadFile(results[i])
				if e != nil {
					t.Fatal(e)
				}
				var o Outcome
				if e = json.Unmarshal(data, &o); e != nil {
					t.Fatal(e)
				}
				out = append(out, o)
				switch o.Result.Status {
				case postgres.Committed:
					commits++
				case postgres.Rejected:
					if o.Result.SQLState != "23P01" {
						t.Fatal(o)
					}
					rejected++
				default:
					t.Fatal(o)
				}
			}
			if commits != 1 || rejected != 1 {
				t.Fatal(commits, rejected)
			}
			rows := captureRows(t, h)
			if len(rows["r_calendar"]) != 1 || len(rows["requests"]) != 2 {
				t.Fatal("cross-process state/receipts", rows)
			}
			for _, record := range rows["requests"] {
				var r struct {
					Key    string `json:"request_key"`
					Status string `json:"status"`
				}
				if e = json.Unmarshal(record, &r); e != nil {
					t.Fatal(e)
				}
				i, e := strconv.Atoi(r.Key[len("peer_"):])
				if e != nil || i < 0 || i > 1 {
					t.Fatal(r, e)
				}
				expected := "accepted"
				if out[i].Result.Status == postgres.Committed {
					expected = "committed"
				}
				if r.Status != expected {
					t.Fatal("receipt coupling", r, out[i])
				}
			}
			evidence(t, map[string]any{"admission": a, "owned_child_pids": []int{commands[0].Process.Pid, commands[1].Process.Pid}, "native_waiters": 2, "outcomes": out, "rows": rows, "external_interaction": "owner transaction gate + two independently scheduled OS processes"})
		})
	}
}
