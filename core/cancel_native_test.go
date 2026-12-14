//go:build postgres

package core

import (
	"actionguard.dev/actionguard/postgres"
	"actionguard.dev/experimental-core/internal/testdb"
	"context"
	"fmt"
	"testing"
	"time"
)

// Cancellation is triggered at a native lock barrier, not by sleeping. The
// owner's counter lock stays held through shutdown, so cancellation must really
// interrupt the business statement and release the host-owned execution.
func TestCoreNativeCancellation(t *testing.T) {
	for _, ad := range []postgres.AdmissionProtocol{postgres.AdmissionV1, postgres.AdmissionV2} {
		for _, policy := range []Policy{Direct, Pairwise, Indexed, Adaptive} {
			t.Run(fmt.Sprintf("%s/%s", ad, policy), func(t *testing.T) {
				f := testdb.New(t)
				if e := f.Owner.SeedCounter(f.Ctx, "credits", "tenant", []string{"a"}, 5); e != nil {
					t.Fatal(e)
				}
				h, e := Open(f.Ctx, nativeConfig(f, ad, policy, nil))
				if e != nil {
					t.Fatal(e)
				}
				defer closeCore(t, h)
				digest, e := h.Compile(f.Ctx, f.Counter)
				if e != nil {
					t.Fatal(e)
				}
				request, e := h.Bind(f.Ctx, digest, []byte(`{"account":"a","amount":"1"}`), "tenant", "cancel")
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
				ctx, cancel := context.WithCancel(f.Ctx)
				defer cancel()
				type answer struct {
					result postgres.Result
					err    error
				}
				done := make(chan answer, 1)
				go func() { r, e := h.Execute(ctx, request); done <- answer{r, e} }()
				timer := time.NewTimer(10 * time.Second)
				defer timer.Stop()
				tick := time.NewTicker(5 * time.Millisecond)
				defer tick.Stop()
				backend := 0
			barrier:
				for {
					select {
					case a := <-done:
						t.Fatal("execution returned before cancellation barrier", a)
					case <-timer.C:
						t.Fatal("native barrier timeout")
					case <-tick.C:
						if e = f.SQL.QueryRowContext(f.Ctx, "SELECT coalesce(max(pid),0) FROM pg_stat_activity WHERE usename=$1 AND cardinality(pg_blocking_pids(pid))>0 AND query LIKE '%r_credits%'", f.Role).Scan(&backend); e != nil {
							t.Fatal(e)
						}
						if backend > 0 {
							break barrier
						}
					}
				}
				cancel()
				var outcome answer
				select {
				case outcome = <-done:
				case <-f.Ctx.Done():
					t.Fatal(f.Ctx.Err())
				}
				if outcome.err != nil || outcome.result.Status != postgres.Canceled || outcome.result.AdmissionAttempts != 1 || outcome.result.BusinessAttempts != 1 || outcome.result.AutomaticRetryEligible {
					t.Fatal("native cancellation classification", outcome)
				}
				shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
				defer stop()
				if e = h.Shutdown(shutdown); e != nil {
					t.Fatal("canceled execution retained host work", e)
				}
				var active int
				if e = f.SQL.QueryRowContext(f.Ctx, "SELECT count(*) FROM pg_stat_activity WHERE usename=$1 AND xact_start IS NOT NULL", f.Role).Scan(&active); e != nil || active != 0 {
					t.Fatal("live transaction after shutdown", active, e)
				}
				if e = guard.Rollback(); e != nil {
					t.Fatal(e)
				}
				if f.Value(t, "tenant") != 5 {
					t.Fatal("canceled statement changed business state")
				}
				rows := f.Rows(t)
				if len(rows["requests"]) != 1 {
					t.Fatal("admission receipt count", rows)
				}
				testdb.Evidence(t, map[string]any{"outcome": outcome.result, "blocked_backend": backend, "live_transactions_after_shutdown": active, "rows": rows})
			})
		}
	}
}
