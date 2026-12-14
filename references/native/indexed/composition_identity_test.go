//go:build postgres

package indexed

import (
	"actionguard.dev/actionguard/catalog"
	"actionguard.dev/actionguard/postgres"
	"testing"
)

func TestCompositionIdentityCatalog(t *testing.T) {
	for _, protocol := range []Protocol{V1, V2} {
		t.Run(string(protocol), func(t *testing.T) {
			h := pgHarness(t)
			plan, program := h.plan(t, false)
			for _, tenant := range []string{"tenant", "other"} {
				if e := h.owner.SeedCounter(h.ctx, "credits", tenant, []string{"a"}, 50); e != nil {
					t.Fatal(e)
				}
			}
			c := config()
			c.Protocol = protocol
			s, e := NewWithExecutor(h.run, c, postgres.PrelockV1Locking)
			if e != nil {
				t.Fatal(e)
			}
			defer shutdown(t, s)
			prepared, e := Prepare(plan, program, payload("a", "-1", 0, 1), "tenant", "same")
			if e != nil {
				t.Fatal(e)
			}
			hs := make([]*Handle, 16)
			for i := range hs {
				hs[i] = submit(t, s, h.ctx, prepared)
			}
			commits, replays := 0, 0
			for _, x := range hs {
				o := wait(t, h.ctx, x)
				if o.Result.Status == postgres.Committed {
					commits++
				} else if o.Result.Status == postgres.Replayed {
					replays++
				} else {
					t.Fatal(o)
				}
			}
			if commits != 1 || replays != 15 || h.value(t, "tenant", "a") != 49 {
				t.Fatal(commits, replays)
			}
			changed, e := Prepare(plan, program, payload("a", "-2", 0, 1), "tenant", "same")
			if e != nil {
				t.Fatal(e)
			}
			if r := wait(t, h.ctx, submit(t, s, h.ctx, changed)).Result; r.Status != postgres.Rejected || r.Code != "request_identity_mismatch" {
				t.Fatal(r)
			}
			other, e := Prepare(plan, program, payload("a", "-1", 0, 1), "other", "same")
			if e != nil {
				t.Fatal(e)
			}
			if r := wait(t, h.ctx, submit(t, s, h.ctx, other)).Result; r.Status != postgres.Committed {
				t.Fatal(r)
			}
			def := h.def.Definition()
			def.Version = "2"
			next, e := catalog.New(def)
			if e != nil {
				t.Fatal(e)
			}
			if e = h.owner.ChangeCatalog(h.ctx, 1, next); e != nil {
				t.Fatal(e)
			}
			stale, e := Prepare(plan, program, payload("a", "1", 0, 1), "tenant", "new_stale")
			if e != nil {
				t.Fatal(e)
			}
			if r := wait(t, h.ctx, submit(t, s, h.ctx, stale)).Result; r.Status != postgres.Stale {
				t.Fatal(r)
			}
			if r := wait(t, h.ctx, submit(t, s, h.ctx, prepared)).Result; r.Status != postgres.Replayed {
				t.Fatal(r)
			}
			var count int
			if e = h.sql.QueryRowContext(h.ctx, "SELECT count(*) FROM "+h.tab("requests")+" WHERE request_key='new_stale'").Scan(&count); e != nil || count != 0 {
				t.Fatal("stale tentative persistence", e, count)
			}
			if h.value(t, "tenant", "a") != 49 || h.value(t, "other", "a") != 49 {
				t.Fatal("tenant/duplicate effects")
			}
			r := h.run.Reconcile(h.ctx, "tenant", "same", prepared.bound.Fingerprint())
			if r.Status != postgres.Replayed {
				t.Fatal("reconcile", r)
			}
			evidence(t, map[string]any{"protocol": protocol, "committed": commits, "replayed": replays, "stale_rows": count, "tenant_value": 49, "other_value": 49, "reconciled": r, "oracle": "PASS"})
		})
	}
}
