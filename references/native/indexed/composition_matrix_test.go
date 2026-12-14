//go:build postgres

package indexed

import (
	"actionguard.dev/actionguard/postgres"
	"fmt"
	"testing"
)

func TestCompositionProtocolMatrix(t *testing.T) {
	for _, a := range []Protocol{V1, V2} {
		for _, locking := range []postgres.LockingProtocol{postgres.LegacyLocking, postgres.PrelockV1Locking} {
			for _, policy := range []string{"direct", "pairwise", "indexed"} {
				t.Run(fmt.Sprintf("%s/%s/%s", a, locking, policy), func(t *testing.T) {
					h := pgHarness(t)
					plan, program := h.plan(t, false)
					if e := h.owner.SeedCounter(h.ctx, "credits", "tenant", []string{"a"}, 50); e != nil {
						t.Fatal(e)
					}
					p, e := Prepare(plan, program, payload("a", "-1", 0, 1), "tenant", "matrix")
					if e != nil {
						t.Fatal(e)
					}
					c := config()
					c.Protocol = a
					c.Strategy = Strategy(policy)
					var s *Scheduler
					if policy != "direct" {
						s, e = NewWithExecutor(h.run, c, locking)
						if e != nil {
							t.Fatal(e)
						}
						defer shutdown(t, s)
					}
					results := []postgres.Result{}
					for _, want := range []postgres.Status{postgres.Committed, postgres.Replayed} {
						var r postgres.Result
						if policy == "direct" {
							r, e = DirectWithExecutor(h.ctx, h.run, p, a, locking, c.Policy)
							if e != nil {
								t.Fatal(e)
							}
						} else {
							o := wait(t, h.ctx, submit(t, s, h.ctx, p))
							if o.Result == nil {
								t.Fatal(o)
							}
							r = *o.Result
						}
						results = append(results, r)
						if r.Status != want {
							t.Fatal(r)
						}
					}
					if h.value(t, "tenant", "a") != 49 {
						t.Fatal("effect duplication")
					}
					evidence(t, map[string]any{"admission": a, "locking": locking, "policy": policy, "results": results, "rows": captureRows(t, h)})
				})
			}
		}
	}
}
