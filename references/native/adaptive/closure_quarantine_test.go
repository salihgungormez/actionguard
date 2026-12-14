//go:build postgres

package adaptive

import (
	"actionguard.dev/actionguard/postgres"
	"context"
	"fmt"
	"testing"
	"time"
)

func TestAdaptiveClosureQuarantine(t *testing.T) {
	for _, a := range []postgres.AdmissionProtocol{postgres.AdmissionV1, postgres.AdmissionV2} {
		for _, policy := range []Policy{SerialDirect, Pairwise, Indexed} {
			for _, delivered := range []bool{false, true} {
				cutName := "before_send"
				if delivered {
					cutName = "after_commit"
				}
				t.Run(fmt.Sprintf("%s/%s/%s", a, policy, cutName), func(t *testing.T) {
					h := pgHarness(t)
					plan, p := h.plan(t, true)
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
					c.Admission = a
					c.Policy = policy
					c.MaxOutstanding = 8
					c.Workers = 4
					release := make(chan struct{})
					returned := make(chan Outcome, 1)
					factory := nativeFactory(cut, c)
					created := 0
					e, err := newEngine(c, func(policy Policy) (backend, error) {
						created++
						b, err := factory(policy)
						if err != nil {
							return nil, err
						}
						return &nativeEpochBarrier{b, h.ctx, release, returned}, nil
					})
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() {
						select {
						case <-release:
						default:
							close(release)
						}
						ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
						defer cancel()
						if err := e.Shutdown(ctx); err != ErrUnresolved {
							t.Error("expected sticky uncertain shutdown", err)
						}
					})
					activePrep := nativePreparedMixed(t, h, plan, p, "unresolved")
					active := nativeSubmit(t, h.ctx, e, activePrep)
					select {
					case o := <-returned:
						if o.Result == nil || o.Result.Status != postgres.Unknown {
							t.Fatal(o)
						}
					case <-h.ctx.Done():
						t.Fatal(h.ctx.Err())
					}
					queued := []*Handle{}
					for i := 0; i < 7; i++ {
						queued = append(queued, nativeSubmit(t, h.ctx, e, nativePreparedMixed(t, h, plan, p, fmt.Sprint("never_dispatched_", i))))
					}
					if _, err = e.Submit(h.ctx, activePrep); err != ErrBackpressure {
						t.Fatal("bounded ingress did not reject overflow", err)
					}
					queued[6].Cancel()
					canceled := nativeOutcome(t, h.ctx, queued[6])
					if canceled.Local != "canceled_before_start" {
						t.Fatal(canceled)
					}
					queued = queued[:6]
					queued = append(queued, nativeSubmit(t, h.ctx, e, nativePreparedMixed(t, h, plan, p, "replacement_queued")))
					if _, err = e.Submit(h.ctx, activePrep); err != ErrBackpressure {
						t.Fatal("capacity after replacement", err)
					}
					close(release)
					outcome := nativeOutcome(t, h.ctx, active)
					locals := []Outcome{canceled}
					for _, q := range queued {
						o := nativeOutcome(t, h.ctx, q)
						locals = append(locals, o)
						if o.Local != "closed_before_start" || o.Result != nil || o.Epoch != 0 {
							t.Fatal("uncertainty allowed later dispatch", o)
						}
					}
					ctx, cancel := context.WithTimeout(h.ctx, 5*time.Second)
					defer cancel()
					if err = e.Shutdown(ctx); err != ErrUnresolved {
						t.Fatal(err)
					}
					s := e.Snapshot()
					if created != 1 || s.Epoch != 1 || s.Quarantined != 1 || s.Outstanding != 1 || !s.Closed || s.Queued != 0 || len(s.Decisions) != 1 {
						t.Fatal("unsafe backend replacement/release", created, s)
					}
					if observed.Load() != delivered || outcome.Result == nil || outcome.Result.AdmissionAttempts != 1 || outcome.Result.BusinessAttempts != 1 {
						t.Fatal("actual COMMIT/retry", outcome)
					}
					reconciliation := h.run.Reconcile(h.ctx, "tenant", "unresolved", activePrep.bound.Fingerprint())
					want := postgres.Unknown
					value := int64(50)
					ranges, committed, accepted := 0, 0, 1
					if delivered {
						want = postgres.Replayed
						value = 49
						ranges, committed, accepted = 1, 1, 0
					}
					if reconciliation.Status != want || h.value(t, "tenant", "artist") != value {
						t.Fatal("native uncertainty state", reconciliation)
					}
					assertRows(t, h, ranges, committed, accepted)
					if _, err = e.Submit(h.ctx, activePrep); err != ErrClosed || e.Snapshot().Quarantined != 1 {
						t.Fatal("reconciliation cleared quarantine", err)
					}
					evidence(t, map[string]any{"config": c, "delivered": delivered, "server_commit_observed": observed.Load(), "outcome": outcome, "not_dispatched": locals, "reconciliation": reconciliation, "snapshot": s, "created_backends": created, "rows": captureRows(t, h), "overflow_rejections": 2})
				})
			}
		}
	}
}
