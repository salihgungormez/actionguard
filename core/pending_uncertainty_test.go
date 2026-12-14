//go:build postgres

package core

import (
	a "actionguard.dev/actionguard/adaptive"
	"actionguard.dev/actionguard/postgres"
	"actionguard.dev/experimental-core/intent"
	"actionguard.dev/experimental-core/internal/testdb"
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

// A real PostgreSQL lock barrier keeps the first call running while a second
// request enters the controller's pending queue. The COMMIT cut then must close
// pending admission without executing it, for fixed as well as adaptive modes.
func TestCorePendingQuarantine(t *testing.T) {
	for _, ad := range []postgres.AdmissionProtocol{postgres.AdmissionV1, postgres.AdmissionV2} {
		for _, policy := range []Policy{Pairwise, Indexed, Adaptive} {
			for _, delivered := range []bool{false, true} {
				cut := "before_send"
				if delivered {
					cut = "after_commit"
				}
				t.Run(fmt.Sprintf("%s/%s/%s", ad, policy, cut), func(t *testing.T) {
					f := testdb.New(t)
					history := map[string]any{"admission": ad, "policy": policy, "delivered": delivered, "stage": "fixture"}
					t.Cleanup(func() {
						history["failed"] = t.Failed()
						ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
						defer stop()
						rows, e := f.Snapshot(ctx)
						history["rows"] = rows
						if e != nil {
							history["snapshot_error"] = e.Error()
						}
						testdb.Evidence(t, history)
					})
					if e := f.Owner.SeedCounter(f.Ctx, "credits", "tenant", []string{"a"}, 5); e != nil {
						t.Fatal(e)
					}
					store, e := intent.New(filepath.Join(t.TempDir(), "intent"), 16)
					if e != nil {
						t.Fatal(e)
					}
					dsn, seen := commitProxy(t, f.DSN, delivered)
					cfg := nativeConfig(f, ad, policy, store)
					cfg.DSN = dsn
					h, e := Open(f.Ctx, cfg)
					if e != nil {
						t.Fatal(e)
					}
					defer closeCore(t, h)
					digest, e := h.Compile(f.Ctx, f.Counter)
					if e != nil {
						t.Fatal(e)
					}
					request, e := h.Bind(f.Ctx, digest, []byte(`{"account":"a","amount":"1"}`), "tenant", "uncertain")
					if e != nil {
						t.Fatal(e)
					}
					pending, e := h.Bind(f.Ctx, digest, []byte(`{"account":"a","amount":"1"}`), "tenant", "never_admitted")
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
					type answer struct {
						result postgres.Result
						err    error
					}
					activeDone := make(chan answer, 1)
					pendingDone := make(chan answer, 1)
					go func() { r, e := h.Execute(f.Ctx, request); activeDone <- answer{r, e} }()
					timer := time.NewTimer(10 * time.Second)
					defer timer.Stop()
					tick := time.NewTicker(5 * time.Millisecond)
					defer tick.Stop()
					backend := 0
				barrier:
					for {
						select {
						case x := <-activeDone:
							t.Fatal("returned before PostgreSQL barrier", x)
						case <-timer.C:
							t.Fatal("PostgreSQL barrier timeout")
						case <-tick.C:
							if e = f.SQL.QueryRowContext(f.Ctx, "SELECT coalesce(max(pid),0) FROM pg_stat_activity WHERE usename=$1 AND cardinality(pg_blocking_pids(pid))>0 AND query LIKE '%r_credits%'", f.Role).Scan(&backend); e != nil {
								t.Fatal(e)
							}
							if backend > 0 {
								break barrier
							}
						}
					}
					go func() { r, e := h.Execute(f.Ctx, pending); pendingDone <- answer{r, e} }()
				queued:
					for {
						select {
						case x := <-pendingDone:
							t.Fatal("pending returned before cut", x)
						case <-timer.C:
							t.Fatal("pending barrier timeout")
						case <-tick.C:
							s, _ := h.SchedulingSnapshot()
							if s.Queued == 1 {
								history["pending_before_cut"] = s
								break queued
							}
						}
					}
					if e = guard.Rollback(); e != nil {
						t.Fatal(e)
					}
					var active, queuedResult answer
					select {
					case active = <-activeDone:
					case <-f.Ctx.Done():
						t.Fatal(f.Ctx.Err())
					}
					select {
					case queuedResult = <-pendingDone:
					case <-f.Ctx.Done():
						t.Fatal(f.Ctx.Err())
					}
					history["outcome"] = active.result
					history["pending_outcome"] = queuedResult.result
					history["server_commit_seen"] = seen.Load()
					history["stage"] = "execute_returned"
					history["blocked_backend"] = backend
					if active.err != nil || active.result.Status != postgres.Unknown || active.result.AdmissionAttempts != 1 || active.result.BusinessAttempts != 1 || active.result.AutomaticRetryEligible || seen.Load() != delivered {
						t.Fatal("wire uncertainty", active)
					}
					if queuedResult.err != nil || queuedResult.result.Status != postgres.Canceled || queuedResult.result.Code != "closed_before_start" || queuedResult.result.AdmissionAttempts != 0 || queuedResult.result.BusinessAttempts != 0 {
						t.Fatal("pending execution escaped", queuedResult)
					}
					snapshot, _ := h.SchedulingSnapshot()
					history["quarantine_after_return"] = snapshot
					if snapshot.Quarantined != 1 || snapshot.Outstanding != 1 || !snapshot.Closed {
						t.Fatal("ownership lost", snapshot)
					}
					reader, e := Open(f.Ctx, nativeConfig(f, ad, Direct, store))
					if e != nil {
						t.Fatal(e)
					}
					defer closeCore(t, reader)
					records, _, e := store.Page("", 16)
					if e != nil || len(records) != 2 {
						t.Fatal(records, e)
					}
					history["intentions"] = records
					observation, e := reader.Observe(f.Ctx, "tenant", "uncertain", request.Fingerprint())
					if e != nil {
						t.Fatal(e)
					}
					want := postgres.Unknown
					if delivered {
						want = postgres.Replayed
					}
					if observation.Status != want {
						t.Fatal(observation)
					}
					history["observation"] = observation
					history["before_resume"] = f.Rows(t)
					snapshot, _ = h.SchedulingSnapshot()
					history["quarantine_after_observe"] = snapshot
					if _, e = reader.Compile(f.Ctx, f.Counter); e != nil {
						t.Fatal(e)
					}
					var saved intent.Record
					for _, r := range records {
						if r.Key == "uncertain" {
							saved = r
						}
					}
					resumed, e := reader.BindIntention(f.Ctx, saved)
					if e != nil {
						t.Fatal(e)
					}
					final, e := reader.Execute(f.Ctx, resumed)
					want = postgres.Committed
					if delivered {
						want = postgres.Replayed
					}
					if e != nil || final.Status != want || f.Value(t, "tenant") != 4 {
						t.Fatal("explicit resumption", final, e)
					}
					history["explicit_resume"] = final
					history["stage"] = "explicit_resume_completed"
					snapshot, _ = h.SchedulingSnapshot()
					history["quarantine_after_explicit_resume"] = snapshot
					if snapshot.Quarantined != 1 || snapshot.Outstanding != 1 || !snapshot.Closed {
						t.Fatal("other owner cleared quarantine", snapshot)
					}
					rejected, e := h.Execute(f.Ctx, request)
					history["original_owner_rejected"] = rejected
					if e != nil || rejected.Status != postgres.Rejected || rejected.AdmissionAttempts != 0 || rejected.BusinessAttempts != 0 {
						t.Fatal("old owner dispatched", rejected, e)
					}
					rows := f.Rows(t)
					if len(rows["requests"]) != 1 {
						t.Fatal("pending identity was admitted", rows["requests"])
					}
					if policy != Adaptive && snapshot.Policy != a.Policy(policy) {
						t.Fatal("fixed policy changed", snapshot)
					}
				})
			}
		}
	}
}
