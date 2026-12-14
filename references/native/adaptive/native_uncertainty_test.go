//go:build postgres

package adaptive

import (
	"actionguard.dev/actionguard/postgres"
	"context"
	"fmt"
	"testing"
	"time"
)

// Owned proxy forwards actual PostgreSQL protocol traffic. It cuts a real
// business COMMIT before send or suppresses its genuine successful response.
// This is real socket failure, not a synthetic Result or fake database.
func TestAdaptiveNativeCommitUncertainty(t *testing.T) {
	for _, admission := range []postgres.AdmissionProtocol{postgres.AdmissionV1, postgres.AdmissionV2} {
		for _, policy := range []Policy{SerialDirect, Pairwise, Indexed} {
			for _, delivered := range []bool{false, true} {
				cutName := "before_send"
				if delivered {
					cutName = "after_commit"
				}
				t.Run(fmt.Sprintf("%s/%s/%s", admission, policy, cutName), func(t *testing.T) {
					h := pgHarness(t)
					plan, program := h.plan(t, true)
					if err := h.owner.SeedCounter(h.ctx, "credits", "tenant", []string{"artist"}, 50); err != nil {
						t.Fatal(err)
					}
					dsn, observed := commitProxy(t, h.runtimeDSN, delivered)
					cut, err := postgres.Open(h.ctx, dsn, h.schema)
					if err != nil {
						t.Fatal(err)
					}
					defer cut.Close()
					c := testConfig()
					c.Admission = admission
					c.Mode = Fixed
					c.Policy = policy
					e, err := New(cut, c)
					if err != nil {
						t.Fatal(err)
					}
					defer e.Close()
					p, err := Prepare(plan, program, payload("artist", "-1", 0, 1), "tenant", "uncertain")
					if err != nil {
						t.Fatal(err)
					}
					o := nativeOutcome(t, h.ctx, nativeSubmit(t, h.ctx, e, p))
					if o.Result == nil || o.Result.Status != postgres.Unknown || o.Result.AutomaticRetryEligible || o.Result.AdmissionAttempts != 1 || o.Result.BusinessAttempts != 1 {
						t.Fatal("ambiguous COMMIT automatically retried or misclassified", o)
					}
					ctx, cancel := context.WithTimeout(h.ctx, 5*time.Second)
					defer cancel()
					if err = e.Shutdown(ctx); err != ErrUnresolved {
						t.Fatal("uncertainty barrier not retained", err)
					}
					s := e.Snapshot()
					if s.Quarantined != 1 || s.Outstanding != 1 || s.ChargedBytes <= 0 || s.Epoch != 1 || !s.Closed {
						t.Fatal("premature resource release", s)
					}
					if _, err = e.Submit(h.ctx, p); err != ErrClosed {
						t.Fatal("quarantined engine reopened", err)
					}
					if observed.Load() != delivered {
						t.Fatal("actual wire COMMIT observation", observed.Load(), delivered)
					}
					reconciliation := h.run.Reconcile(h.ctx, "tenant", "uncertain", p.bound.Fingerprint())
					wantStatus := postgres.Unknown
					wantValue := int64(50)
					wantRange, wantCommit, wantAccepted := 0, 0, 1
					if delivered {
						wantStatus = postgres.Replayed
						wantValue = 49
						wantRange, wantCommit, wantAccepted = 1, 1, 0
					}
					if reconciliation.Status != wantStatus || h.value(t, "tenant", "artist") != wantValue {
						t.Fatal("independent state/reconciliation", reconciliation)
					}
					assertRows(t, h, wantRange, wantCommit, wantAccepted)
					// Observation, even confirmed committed, never clears the old quarantine.
					if _, err = e.Submit(h.ctx, p); err != ErrClosed || e.Snapshot().Quarantined != 1 {
						t.Fatal("reconciliation released ownership", err, e.Snapshot())
					}
					// Explicit caller resumption in a distinct lifecycle domain, never automatic replay.
					replacement := nativeEngine(t, h, c)
					resumed := nativeOutcome(t, h.ctx, nativeSubmit(t, h.ctx, replacement, p))
					want := postgres.Committed
					if delivered {
						want = postgres.Replayed
					}
					if resumed.Result == nil || resumed.Result.Status != want || h.value(t, "tenant", "artist") != 49 {
						t.Fatal("same identity caused duplicate/lost mutation", resumed)
					}
					assertRows(t, h, 1, 1, 0)
					assertReceipt(t, h, p, "tenant", "uncertain", "committed")
					evidence(t, map[string]any{"kind": "real_socket_commit_cut", "admission": admission, "policy": policy, "delivered": delivered, "server_commit_observed": observed.Load(), "outcome": o, "quarantine": s, "reconciliation": reconciliation, "resumed": resumed, "rows": captureRows(t, h), "config": c})
				})
			}
		}
	}
}
