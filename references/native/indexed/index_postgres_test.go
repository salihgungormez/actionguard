//go:build postgres

package indexed

import (
	"actionguard.dev/actionguard/contract"
	"actionguard.dev/actionguard/expr"
	"actionguard.dev/actionguard/postgres"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func captureRows(t *testing.T, h *pgFixture) map[string][]json.RawMessage {
	t.Helper()
	data := map[string][]json.RawMessage{}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, table := range []string{"r_credits", "r_calendar", "requests"} {
		rows, e := h.sql.QueryContext(ctx, "SELECT row_to_json(x)::text FROM "+h.tab(table)+" x ORDER BY row_to_json(x)::text")
		if e != nil {
			t.Fatal(e)
		}
		data[table] = []json.RawMessage{}
		for rows.Next() {
			var s string
			if e = rows.Scan(&s); e != nil {
				rows.Close()
				t.Fatal(e)
			}
			data[table] = append(data[table], json.RawMessage(s))
		}
		e = rows.Err()
		rows.Close()
		if e != nil {
			t.Fatal(e)
		}
	}
	return data
}
func TestSchedulerPostgresIntervalOnlyIndex(t *testing.T) {
	for _, protocol := range []Protocol{V1, V2} {
		for _, strategy := range []Strategy{Pairwise, Indexed} {
			for _, overlap := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/overlap_%v", protocol, strategy, overlap), func(t *testing.T) {
					h := pgHarness(t)
					start, end := expr.Source{Op: "param", Name: ptr("start")}, expr.Source{Op: "param", Name: ptr("end")}
					src := contract.Source{Language: contract.Language, Name: "intervalonly", Version: "1", Catalog: "inkwise", CatalogVersion: "1", Parameters: []contract.Parameter{{Name: "start", Type: expr.Instant}, {Name: "end", Type: expr.Instant}}, Resources: []contract.Resource{{Name: "calendar", Kind: "reservations", KeyArity: 1}}, Invariants: []contract.Invariant{{Kind: "non_overlapping", Resource: "calendar"}}, Operations: []contract.Operation{{Kind: "reserve_interval", Resource: "calendar", Keys: []expr.Source{lit(expr.ID, "artist")}, Start: &start, End: &end}}}
					raw, _ := json.Marshal(src)
					program, e := h.owner.Register(h.ctx, raw)
					if e != nil {
						t.Fatal(e)
					}
					plan, e := h.run.Compile(h.ctx, program)
					if e != nil {
						t.Fatal(e)
					}
					c := config()
					c.Strategy = strategy
					c.Protocol = protocol
					c.Workers = 4
					s, e := New(h.run, c)
					if e != nil {
						t.Fatal(e)
					}
					defer shutdown(t, s)
					handles := []*Handle{}
					expectedFingerprints := []string{}
					inputs := []json.RawMessage{}
					for i := 0; i < 8; i++ {
						lo := i
						if overlap {
							lo = 0
						}
						input, _ := json.Marshal(map[string]string{"start": fmt.Sprintf("2026-12-11T10:%02d:00Z", lo), "end": fmt.Sprintf("2026-12-11T10:%02d:00Z", lo+1)})
						p, e := Prepare(plan, program, input, "tenant", fmt.Sprint("interval_", i))
						if e != nil {
							t.Fatal(e)
						}
						handles = append(handles, submit(t, s, h.ctx, p))
						expectedFingerprints = append(expectedFingerprints, p.bound.Fingerprint())
						inputs = append(inputs, input)
					}
					outcomes := []Outcome{}
					commits := 0
					for _, handle := range handles {
						o := wait(t, h.ctx, handle)
						outcomes = append(outcomes, o)
						if o.Result == nil {
							t.Fatal(o)
						}
						switch o.Result.Status {
						case postgres.Committed:
							commits++
						case postgres.Rejected:
						default:
							t.Fatal(o)
						}
					}
					var count, bad int
					if e = h.sql.QueryRowContext(h.ctx, "SELECT count(*) FROM "+h.tab("r_calendar")).Scan(&count); e != nil || count != commits {
						t.Fatal(count, commits, e)
					}
					if e = h.sql.QueryRowContext(h.ctx, "SELECT count(*) FROM "+h.tab("r_calendar")+" a JOIN "+h.tab("r_calendar")+" b ON a.ctid<b.ctid AND a.tenant_id=b.tenant_id AND a.key_tuple=b.key_tuple AND a.during && b.during").Scan(&bad); e != nil || bad != 0 {
						t.Fatal(bad, e)
					}
					want := 8
					if overlap {
						want = 1
					}
					if commits != want {
						t.Fatal("unexpected committed reservation count", commits, want)
					}
					for i, o := range outcomes {
						var storedStatus, storedFP string
						if err := h.sql.QueryRowContext(h.ctx, "SELECT status,fingerprint FROM "+h.tab("requests")+" WHERE tenant_id='tenant' AND request_key=$1", fmt.Sprint("interval_", i)).Scan(&storedStatus, &storedFP); err != nil {
							t.Fatal(err)
						}
						if storedFP != expectedFingerprints[i] || o.Result.Fingerprint != expectedFingerprints[i] || (o.Result.Status == postgres.Committed && storedStatus != "committed") || (o.Result.Status == postgres.Rejected && storedStatus != "accepted") {
							t.Fatal("independent receipt mismatch", storedStatus, storedFP, o)
						}
						r := h.run.Reconcile(h.ctx, "tenant", fmt.Sprint("interval_", i), o.Result.Fingerprint)
						if o.Result.Status == postgres.Committed && r.Status != postgres.Replayed {
							t.Fatal(r)
						}
					}
					evidence(t, map[string]any{"strategy": strategy, "protocol": protocol, "overlap": overlap, "inputs": inputs, "outcomes": outcomes, "rows": captureRows(t, h), "commits": commits, "oracle": "PASS", "index_stats": s.IndexStats()})
				})
			}
		}
	}
}

func captureFixtureRows(t *testing.T, h *pgFixture) {
	t.Helper()
	data := captureRows(t, h)
	if dir := os.Getenv("ACTIONGUARD_HISTORY_DIR"); dir != "" {
		raw, e := json.MarshalIndent(map[string]any{"schema": h.schema, "rows": data, "source": "independent final SQL rowsets", "failed": t.Failed()}, "", "  ")
		if e != nil {
			t.Fatal(e)
		}
		if e = os.MkdirAll(dir, 0700); e != nil {
			t.Fatal(e)
		}
		path := filepath.Join(dir, h.schema+"-sql-rows.json")
		f, e := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if e != nil {
			t.Fatal(e)
		}
		_, e = f.Write(raw)
		closeErr := f.Close()
		if e != nil || closeErr != nil {
			t.Fatal(e, closeErr)
		}
	}
}
