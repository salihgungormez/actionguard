//go:build postgres

package indexed

import (
	"actionguard.dev/actionguard/postgres"
	"testing"
)

func TestCompositionAmbiguousCommit(t *testing.T) {
	for _, protocol := range []Protocol{V1, V2} {
		for _, strategy := range []Strategy{Pairwise, Indexed} {
			for _, delivered := range []bool{false, true} {
				name := string(protocol) + "/" + string(strategy) + "/before_send"
				if delivered {
					name = string(protocol) + "/" + string(strategy) + "/after_commit"
				}
				t.Run(name, func(t *testing.T) {
					h := pgHarness(t)
					plan, program := h.plan(t, true)
					if e := h.owner.SeedCounter(h.ctx, "credits", "tenant", []string{"a"}, 50); e != nil {
						t.Fatal(e)
					}
					dsn, observed := commitProxy(t, h.runtimeDSN, delivered)
					cut, e := postgres.Open(h.ctx, dsn, h.schema)
					if e != nil {
						t.Fatal(e)
					}
					defer cut.Close()
					c := config()
					c.Protocol = protocol
					c.Strategy = strategy
					c.Policy.MaxAttempts = 4
					s, e := NewWithExecutor(cut, c, postgres.PrelockV1Locking)
					if e != nil {
						t.Fatal(e)
					}
					p, e := Prepare(plan, program, payload("a", "-1", 0, 1), "tenant", "uncertain")
					if e != nil {
						t.Fatal(e)
					}
					o := wait(t, h.ctx, submit(t, s, h.ctx, p))
					shutdown(t, s)
					if o.Result == nil || o.Result.Status != postgres.Unknown || o.Result.AutomaticRetryEligible || o.Result.AdmissionAttempts != 1 || o.Result.BusinessAttempts != 1 {
						t.Fatal("ambiguous outcome or blind retry", o)
					}
					if observed.Load() != delivered {
						t.Fatal("COMMIT observation mismatch")
					}
					r := h.run.Reconcile(h.ctx, "tenant", "uncertain", p.bound.Fingerprint())
					if delivered && r.Status != postgres.Replayed {
						t.Fatal("lost committed receipt", r)
					}
					if !delivered && r.Status != postgres.Unknown {
						t.Fatal("unsent transaction became success", r)
					}
					// Explicit caller resumption, never an automatic scheduler retry.
					s2, e := NewWithExecutor(h.run, c, postgres.PrelockV1Locking)
					if e != nil {
						t.Fatal(e)
					}
					defer shutdown(t, s2)
					resolved := wait(t, h.ctx, submit(t, s2, h.ctx, p))
					want := postgres.Committed
					if delivered {
						want = postgres.Replayed
					}
					if resolved.Result.Status != want || h.value(t, "tenant", "a") != 49 {
						t.Fatal("same-identity reconciliation", resolved)
					}
					evidence(t, map[string]any{"protocol": protocol, "delivered": delivered, "commit_observed": observed.Load(), "outcome": o, "reconcile": r, "resumed": resolved, "final_value": 49, "oracle": "PASS"})
				})
			}
		}
	}
}
