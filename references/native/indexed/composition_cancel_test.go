//go:build postgres

package indexed

import (
	"actionguard.dev/actionguard/postgres"
	"context"
	"errors"
	"testing"
	"time"
)

func TestCompositionCancellation(t *testing.T) {
	for _, a := range []Protocol{V1, V2} {
		for _, strategy := range []Strategy{Pairwise, Indexed} {
			t.Run(string(a)+"/"+string(strategy), func(t *testing.T) {
				h := pgHarness(t)
				plan, program := h.plan(t, true)
				if e := h.owner.SeedCounter(h.ctx, "credits", "tenant", []string{"a"}, 50); e != nil {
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
				if _, e = guard.ExecContext(h.ctx, "SELECT value FROM "+h.tab("r_credits")+" WHERE tenant_id='tenant' AND key_tuple=$1 FOR UPDATE", sqlKey("a")); e != nil {
					t.Fatal(e)
				}
				c := config()
				c.Protocol = a
				c.Strategy = strategy
				c.Workers = 2
				c.MaxQueued = 1
				s, e := NewWithExecutor(h.run, c, postgres.PrelockV1Locking)
				if e != nil {
					t.Fatal(e)
				}
				defer shutdown(t, s)
				p, e := Prepare(plan, program, payload("a", "-1", 0, 1), "tenant", "running")
				if e != nil {
					t.Fatal(e)
				}
				ctx, cancel := context.WithCancel(h.ctx)
				defer cancel()
				first, e := s.Submit(ctx, p)
				if e != nil {
					t.Fatal(e)
				}
				limit, stop := context.WithTimeout(h.ctx, 5*time.Second)
				defer stop()
				ticker := time.NewTicker(5 * time.Millisecond)
				defer ticker.Stop()
				for {
					var n int
					if e = h.sql.QueryRowContext(limit, "SELECT count(*) FROM pg_stat_activity WHERE usename=$1 AND $2=ANY(pg_blocking_pids(pid))", h.role, holder).Scan(&n); e != nil {
						t.Fatal(e)
					}
					if n == 1 {
						break
					}
					select {
					case <-limit.Done():
						t.Fatal("native counter wait not reached")
					case <-ticker.C:
					}
				}
				q, e := Prepare(plan, program, payload("a", "-1", 0, 1), "tenant", "queued")
				if e != nil {
					t.Fatal(e)
				}
				qc, qcancel := context.WithCancel(h.ctx)
				defer qcancel()
				second, e := s.Submit(qc, q)
				if e != nil {
					t.Fatal(e)
				}
				if _, e = s.Submit(h.ctx, q); !errors.Is(e, ErrBackpressure) {
					t.Fatal("bounded queue", e)
				}
				qcancel()
				qo, e := second.Wait(h.ctx)
				if e != nil || qo.Local != "canceled_before_start" || qo.Result != nil {
					t.Fatal(qo, e)
				}
				var n int
				if e = h.sql.QueryRowContext(h.ctx, "SELECT count(*) FROM "+h.tab("requests")+" WHERE request_key='queued'").Scan(&n); e != nil || n != 0 {
					t.Fatal("queued work reached SQL", n, e)
				}
				cancel()
				ro, e := first.Wait(h.ctx)
				if e != nil || ro.Result == nil || ro.Result.Status != postgres.Canceled {
					t.Fatal(ro, e)
				}
				if e = guard.Rollback(); e != nil {
					t.Fatal(e)
				}
				if h.value(t, "tenant", "a") != 50 {
					t.Fatal("canceled prefix committed")
				}
				if r := h.run.Reconcile(h.ctx, "tenant", "running", p.bound.Fingerprint()); r.Status != postgres.Unknown {
					t.Fatal(r)
				}
				resumed := wait(t, h.ctx, submit(t, s, h.ctx, p))
				if resumed.Result == nil || resumed.Result.Status != postgres.Committed || h.value(t, "tenant", "a") != 49 {
					t.Fatal("explicit reconciliation", resumed)
				}
				shutdown(t, s)
				if s.Snapshot().Active != 0 || s.Snapshot().Queued != 0 {
					t.Fatal(s.Snapshot())
				}
				evidence(t, map[string]any{"admission": a, "strategy": strategy, "queued": qo, "running": ro, "resumed": resumed, "rows": captureRows(t, h), "snapshot": s.Snapshot()})
			})
		}
	}
}
