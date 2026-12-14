//go:build postgres

package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"actionguard.dev/actionguard/catalog"
)

func backend(t *testing.T, ctx context.Context, tx *sql.Tx) int {
	t.Helper()
	var pid int
	if e := tx.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&pid); e != nil {
		t.Fatal(e)
	}
	return pid
}
func blockedBy(t *testing.T, h *harness, pid int) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(h.ctx, 5*time.Second)
	defer cancel()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		var blocked int
		e := h.owner.pool.QueryRowContext(ctx, "SELECT COALESCE((SELECT pid FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)) ORDER BY pid LIMIT 1),0)", pid).Scan(&blocked)
		if e != nil {
			t.Fatal(e)
		}
		if blocked != 0 {
			t.Logf("observed blocker=%d blocked=%d", pid, blocked)
			return blocked
		}
		select {
		case <-ctx.Done():
			t.Fatalf("no observed lock wait behind backend %d", pid)
		case <-ticker.C:
		}
	}
}
func TestPostgresRetryCompleteTransaction(t *testing.T) {
	h := newHarness(t, "10")
	p := h.plan("counter", add())
	h.seed("a", 1)
	locker, e := h.owner.begin(h.ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer rollback(locker)
	pid := backend(t, h.ctx, locker)
	if _, e = locker.ExecContext(h.ctx, "UPDATE "+table(h.owner.schema, "credits")+" SET value=value+1 WHERE key_tuple=$1", oracleKey("a")); e != nil {
		t.Fatal(e)
	}
	b := h.bound(p, "retry", "a", "1", "", "")
	out := make(chan Result, 1)
	go func() { out <- h.run(b) }()
	blockedBy(t, h, pid)
	if e = locker.Commit(); e != nil {
		t.Fatal(e)
	}
	r := <-out
	requireStatus(t, r, Committed)
	if r.BusinessAttempts < 2 {
		t.Fatalf("whole transaction retry not observed: %+v", r)
	}
	if h.value("a") != 3 {
		t.Fatal("retry duplicated or lost a mutation")
	}
	h.oracle()
}
func TestPostgresCatalogFencesActiveAction(t *testing.T) {
	h := newHarness(t, "10")
	p := h.plan("counter", add())
	h.seed("a", 1)
	locker, e := h.owner.begin(h.ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer rollback(locker)
	pid := backend(t, h.ctx, locker)
	if _, e = locker.ExecContext(h.ctx, "SELECT value FROM "+table(h.owner.schema, "credits")+" WHERE key_tuple=$1 FOR UPDATE", oracleKey("a")); e != nil {
		t.Fatal(e)
	}
	b := h.bound(p, "fenced", "a", "1", "", "")
	out := make(chan Result, 1)
	go func() { out <- h.run(b) }()
	executorPID := blockedBy(t, h, pid)
	next := h.def.Definition()
	next.Version = "2"
	def, _ := catalog.New(next)
	migration := make(chan error, 1)
	go func() { migration <- h.owner.ChangeCatalog(h.ctx, 1, def) }()
	blockedBy(t, h, executorPID) // actual server lock graph, not an elapsed-time guess
	rollback(locker)
	requireStatus(t, <-out, Committed)
	e = <-migration
	for attempts := 0; e != nil && errorResult(e, false).Status == Aborted && attempts < 3; attempts++ {
		e = h.owner.ChangeCatalog(h.ctx, 1, def)
	}
	if e != nil {
		t.Fatal(e)
	}
	if h.value("a") != 2 {
		t.Fatal("action not atomic before migration")
	}
	requireStatus(t, h.run(h.bound(p, "after_migration", "a", "1", "", "")), Stale)
}
func TestPostgresCancellationAndConnectionFailure(t *testing.T) {
	for _, terminate := range []bool{false, true} {
		t.Run(fmt.Sprintf("terminate_%t", terminate), func(t *testing.T) {
			h := newHarness(t, "10")
			p := h.plan("counter", add())
			h.seed("a", 1)
			locker, e := h.owner.begin(h.ctx)
			if e != nil {
				t.Fatal(e)
			}
			defer rollback(locker)
			pid := backend(t, h.ctx, locker)
			if _, e = locker.ExecContext(h.ctx, "SELECT value FROM "+table(h.owner.schema, "credits")+" WHERE key_tuple=$1 FOR UPDATE", oracleKey("a")); e != nil {
				t.Fatal(e)
			}
			ctx, cancel := context.WithCancel(h.ctx)
			defer cancel()
			out := make(chan Result, 1)
			b := h.bound(p, "cancel", "a", "-1", "", "")
			go func() { out <- h.runtime.ExecuteAdmissionV2(ctx, b, RetryPolicy{MaxAttempts: 1}) }()
			worker := blockedBy(t, h, pid)
			if terminate {
				if _, e = h.owner.pool.ExecContext(h.ctx, "SELECT pg_terminate_backend($1)", worker); e != nil {
					t.Fatal(e)
				}
			} else {
				cancel()
			}
			r := <-out
			if terminate {
				requireStatus(t, r, Infrastructure)
			} else {
				requireStatus(t, r, Canceled)
			}
			rollback(locker)
			if h.value("a") != 1 {
				t.Fatal("precommit failure changed state")
			}
			h.oracle()
		})
	}
}
