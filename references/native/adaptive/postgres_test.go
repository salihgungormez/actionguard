//go:build postgres

package adaptive

import (
	"actionguard.dev/actionguard/postgres"
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestAdaptivePostgres(t *testing.T) {
	for _, mode := range []Mode{Fixed, Adaptive} {
		for _, policy := range []Policy{SerialDirect, Pairwise, Indexed} {
			t.Run(string(mode)+"/"+string(policy), func(t *testing.T) {
				h := pgHarness(t)
				plan, program := h.plan(t, true)
				if e := h.owner.SeedCounter(h.ctx, "credits", "tenant", []string{"artist"}, 50); e != nil {
					t.Fatal(e)
				}
				c := testConfig()
				c.Mode = mode
				c.Policy = policy
				c.MaxOutstanding = 32
				c.BatchSize = 8
				e, err := New(h.run, c)
				if err != nil {
					t.Fatal(err)
				}
				defer e.Close()
				ps := make([]*Prepared, 16)
				for i := range ps {
					ps[i], err = Prepare(plan, program, payload("artist", "-1", 0, 1), "tenant", fmt.Sprint("adaptive_", i))
					if err != nil {
						t.Fatal(err)
					}
				}
				out := make([]Outcome, 16)
				errs := make([]error, 16)
				var wg sync.WaitGroup
				start := make(chan struct{})
				for i := range ps {
					wg.Add(1)
					go func(i int) {
						defer wg.Done()
						<-start
						h, err := e.Submit(h.ctx, ps[i])
						if err != nil {
							errs[i] = err
							return
						}
						out[i], errs[i] = h.Wait(context.Background())
					}(i)
				}
				close(start)
				wg.Wait()
				defer func() {
					evidence(t, map[string]any{"mode": mode, "policy": policy, "outcomes": out, "rows": captureRows(t, h), "snapshot": e.Snapshot(), "failed": t.Failed()})
				}()
				commits, rejected := 0, 0
				for i, o := range out {
					if errs[i] != nil || o.Result == nil {
						t.Fatal(errs[i], o)
					}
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
					var st, fp string
					if err = h.sql.QueryRowContext(h.ctx, "SELECT status,fingerprint FROM "+h.tab("requests")+" WHERE tenant_id='tenant' AND request_key=$1", fmt.Sprint("adaptive_", i)).Scan(&st, &fp); err != nil {
						t.Fatal(err)
					}
					expected := "accepted"
					if o.Result.Status == postgres.Committed {
						expected = "committed"
					}
					if st != expected || fp != ps[i].bound.Fingerprint() {
						t.Fatal("receipt mismatch")
					}
				}
				if commits != 1 || rejected != 15 || h.value(t, "tenant", "artist") != 49 {
					t.Fatal("atomic outcome", commits, rejected)
				}
				var count int
				if err = h.sql.QueryRowContext(h.ctx, "SELECT count(*) FROM "+h.tab("r_calendar")).Scan(&count); err != nil || count != 1 {
					t.Fatal(count, err)
				}
				ctx, cancel := context.WithTimeout(h.ctx, 5*time.Second)
				defer cancel()
				if err = e.Shutdown(ctx); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}
