//go:build postgres

package indexed

import (
	"actionguard.dev/actionguard/catalog"
	"actionguard.dev/actionguard/compiler"
	"actionguard.dev/actionguard/contract"
	"actionguard.dev/actionguard/expr"
	"actionguard.dev/actionguard/postgres"
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"github.com/lib/pq"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var fixtureID atomic.Uint64

type pgFixture struct {
	runtimeDSN string
	source     []byte
	role       string
	ctx        context.Context
	owner, run *postgres.DB
	sql        *sql.DB
	schema     string
	def        *catalog.Descriptor
}

func pgHarness(t *testing.T) *pgFixture {
	t.Helper()
	dsn := os.Getenv("ACTIONGUARD_TEST_DSN")
	if dsn == "" {
		t.Fatal("ACTIONGUARD_TEST_DSN required; no skipped database gate")
	}
	if strings.Contains(dsn, "://") {
		t.Fatal("runner requires explicit libpq key/value DSN")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	t.Cleanup(cancel)
	suffix := fmt.Sprintf("s_%d_%d", os.Getpid(), fixtureID.Add(1))
	schema := "ag_" + suffix
	role := "rt_" + suffix
	admin, e := sql.Open("postgres", dsn)
	if e != nil {
		t.Fatal(e)
	}
	if e = admin.PingContext(ctx); e != nil {
		admin.Close()
		t.Fatal(e)
	}
	if _, e = admin.ExecContext(ctx, "CREATE ROLE "+pq.QuoteIdentifier(role)+" LOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD 'scheduler_test_only'"); e != nil {
		admin.Close()
		t.Fatal(e)
	}
	h := &pgFixture{ctx: ctx, sql: admin, schema: schema, role: role}
	t.Cleanup(func() {
		if h.run != nil {
			h.run.Close()
		}
		if h.owner != nil {
			h.owner.Close()
		}
		clean, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		for _, q := range []string{"DROP SCHEMA IF EXISTS " + pq.QuoteIdentifier(schema) + " CASCADE", "REVOKE EXECUTE ON FUNCTION pg_catalog.pg_control_system() FROM " + pq.QuoteIdentifier(role), "DROP ROLE " + pq.QuoteIdentifier(role)} {
			if _, e := admin.ExecContext(clean, q); e != nil {
				t.Error("owned fixture cleanup", e)
			}
		}
		admin.Close()
	})
	h.owner, e = postgres.Open(ctx, dsn, schema)
	if e != nil {
		t.Fatal(e)
	}
	h.def, e = catalog.New(catalog.Definition{Name: "inkwise", ID: suffix, Version: "1", Resources: []catalog.Resource{{Name: "credits", ID: "credits", Kind: "counter", KeyArity: 1, Max: "1000"}, {Name: "calendar", ID: "calendar", Kind: "reservations", KeyArity: 1}}})
	if e != nil {
		t.Fatal(e)
	}
	if e = h.owner.Bootstrap(ctx, h.def, role); e != nil {
		t.Fatal(e)
	}
	h.runtimeDSN = dsn + " user=" + role + " password=scheduler_test_only"
	h.run, e = postgres.Open(ctx, h.runtimeDSN, schema)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { captureFixtureRows(t, h) })
	return h
}
func (h *pgFixture) tab(name string) string {
	return pq.QuoteIdentifier(h.schema) + "." + pq.QuoteIdentifier(name)
}
func (h *pgFixture) plan(t *testing.T, mixed bool) (*postgres.Plan, *compiler.Program) {
	t.Helper()
	key := expr.Source{Op: "param", Name: ptr("key")}
	delta := expr.Source{Op: "param", Name: ptr("delta")}
	start, end := expr.Source{Op: "param", Name: ptr("start")}, expr.Source{Op: "param", Name: ptr("end")}
	max := "1000"
	s := contract.Source{Language: contract.Language, Name: "scheduled", Version: "1", Catalog: "inkwise", CatalogVersion: "1", Parameters: []contract.Parameter{{Name: "key", Type: expr.ID}, {Name: "delta", Type: expr.Int}, {Name: "start", Type: expr.Instant}, {Name: "end", Type: expr.Instant}}, Resources: []contract.Resource{{Name: "credits", Kind: "counter", KeyArity: 1}}, Invariants: []contract.Invariant{{Kind: "bounded_counter", Resource: "credits", Max: &max}}, Operations: []contract.Operation{{Kind: "add_counter", Resource: "credits", Keys: []expr.Source{key}, Delta: &delta}}}
	if mixed {
		s.Resources = append(s.Resources, contract.Resource{Name: "calendar", Kind: "reservations", KeyArity: 1})
		s.Invariants = append(s.Invariants, contract.Invariant{Kind: "non_overlapping", Resource: "calendar"})
		s.Operations = append(s.Operations, contract.Operation{Kind: "reserve_interval", Resource: "calendar", Keys: []expr.Source{key}, Start: &start, End: &end})
	}
	raw, _ := json.Marshal(s)
	h.source = raw
	program, e := h.owner.Register(h.ctx, raw)
	if e != nil {
		t.Fatal(e)
	}
	plan, e := h.run.Compile(h.ctx, program)
	if e != nil {
		t.Fatal(e)
	}
	return plan, program
}
func ptr(s string) *string { return &s }
func payload(key, delta string, start, end int) []byte {
	b, _ := json.Marshal(map[string]string{"key": key, "delta": delta, "start": fmt.Sprintf("2026-12-11T10:%02d:00Z", start), "end": fmt.Sprintf("2026-12-11T10:%02d:00Z", end)})
	return b
}

// Independent encoding for direct SQL oracle; does not call catalog.Tuple.
func sqlKey(s string) []byte {
	b := make([]byte, 8+len(s))
	binary.BigEndian.PutUint32(b, 1)
	binary.BigEndian.PutUint32(b[4:], uint32(len(s)))
	copy(b[8:], s)
	return b
}
func (h *pgFixture) value(t *testing.T, tenant, key string) int64 {
	t.Helper()
	var n int64
	if e := h.sql.QueryRowContext(h.ctx, "SELECT value FROM "+h.tab("r_credits")+" WHERE tenant_id=$1 AND key_tuple=$2", tenant, sqlKey(key)).Scan(&n); e != nil {
		t.Fatal(e)
	}
	return n
}
func evidence(t *testing.T, data any) {
	t.Helper()
	raw, e := json.MarshalIndent(data, "", "  ")
	if e != nil {
		t.Fatal(e)
	}
	t.Log(string(raw))
	if dir := os.Getenv("ACTIONGUARD_HISTORY_DIR"); dir != "" {
		if e = os.MkdirAll(dir, 0700); e != nil {
			t.Fatal(e)
		}
		name := strings.NewReplacer("/", "_", " ", "_").Replace(t.Name())
		f, e := os.OpenFile(filepath.Join(dir, name+".json"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if e != nil {
			t.Fatal(e)
		}
		_, e = f.Write(raw)
		ce := f.Close()
		if e != nil || ce != nil {
			t.Fatal(e, ce)
		}
	}
}
func TestSchedulerPostgresWorkloads(t *testing.T) {
	for _, protocol := range []Protocol{V1, V2} {
		for _, n := range []int{2, 4, 8, 16, 32} {
			for _, overlap := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/clients_%d/overlap_%v", protocol, n, overlap), func(t *testing.T) {
					h := pgHarness(t)
					plan, program := h.plan(t, true)
					if e := h.owner.SeedCounter(h.ctx, "credits", "tenant", []string{"artist"}, 50); e != nil {
						t.Fatal(e)
					}
					c := config()
					c.Protocol = protocol
					c.Workers = 4
					c.MaxQueued = 64
					s, e := New(h.run, c)
					if e != nil {
						t.Fatal(e)
					}
					defer shutdown(t, s)
					ps := make([]*Prepared, n)
					out := make([]Outcome, n)
					for i := range ps {
						a, b := i, i+1
						if overlap {
							a, b = 0, 1
						}
						ps[i], e = Prepare(plan, program, payload("artist", "1", a, b), "tenant", fmt.Sprintf("r_%d", i))
						if e != nil {
							t.Fatal(e)
						}
					}
					var wg sync.WaitGroup
					start := make(chan struct{})
					errorsCh := make(chan error, n)
					for i := range ps {
						wg.Add(1)
						go func(i int) {
							defer wg.Done()
							<-start
							handle, e := s.Submit(h.ctx, ps[i])
							if e != nil {
								errorsCh <- e
								return
							}
							out[i], e = handle.Wait(h.ctx)
							if e != nil {
								errorsCh <- e
							}
						}(i)
					}
					close(start)
					wg.Wait()
					close(errorsCh)
					for e := range errorsCh {
						t.Error(e)
					}
					committed, rejected := 0, 0
					var receipts []map[string]any
					defer func() {
						evidence(t, map[string]any{"clients": n, "overlap": overlap, "protocol": protocol, "outcomes": out, "committed": committed, "rejected": rejected, "receipts": receipts, "snapshot": s.Snapshot(), "failed": t.Failed()})
					}()
					for i, o := range out {
						if o.Result == nil {
							t.Fatalf("missing executor outcome %+v", o)
						}
						switch o.Result.Status {
						case postgres.Committed:
							committed++
						case postgres.Rejected:
							rejected++
						default:
							t.Fatalf("unexpected serialized workload result %+v", o)
						}
						var st, fp string
						e = h.sql.QueryRowContext(h.ctx, "SELECT status,fingerprint FROM "+h.tab("requests")+" WHERE tenant_id='tenant' AND request_key=$1", fmt.Sprintf("r_%d", i)).Scan(&st, &fp)
						if e != nil {
							t.Fatal(e)
						}
						if fp != ps[i].bound.Fingerprint() || (o.Result.Status == postgres.Committed && st != "committed") || (o.Result.Status == postgres.Rejected && st != "accepted") {
							t.Fatal("receipt mismatch", st, fp, o)
						}
						receipts = append(receipts, map[string]any{"key": fmt.Sprintf("r_%d", i), "status": st, "fingerprint": fp})
					}
					want := n
					if overlap {
						want = 1
					}
					if committed != want || h.value(t, "tenant", "artist") != 50+int64(want) {
						t.Fatal("independent counter effect", committed, want)
					}
					var ranges, bad int
					if e = h.sql.QueryRowContext(h.ctx, "SELECT count(*) FROM "+h.tab("r_calendar")).Scan(&ranges); e != nil {
						t.Fatal(e)
					}
					if e = h.sql.QueryRowContext(h.ctx, "SELECT count(*) FROM "+h.tab("r_calendar")+" a JOIN "+h.tab("r_calendar")+" b ON a.ctid<b.ctid AND a.tenant_id=b.tenant_id AND a.key_tuple=b.key_tuple AND a.during && b.during").Scan(&bad); e != nil || bad != 0 || ranges != want {
						t.Fatal("independent interval oracle", e, bad, ranges, want)
					}
				})
			}
		}
	}
}
func TestSchedulerPostgresIdentityCatalogAndBinding(t *testing.T) {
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
			s, e := New(h.run, c)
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
func TestSchedulerPostgresDirectSelection(t *testing.T) {
	for _, protocol := range []Protocol{V1, V2} {
		t.Run(string(protocol), func(t *testing.T) {
			h := pgHarness(t)
			plan, program := h.plan(t, false)
			if e := h.owner.SeedCounter(h.ctx, "credits", "tenant", []string{"a"}, 50); e != nil {
				t.Fatal(e)
			}
			p, e := Prepare(plan, program, payload("a", "1", 0, 1), "tenant", "direct")
			if e != nil {
				t.Fatal(e)
			}
			r, e := Direct(h.ctx, h.run, p, protocol, postgres.RetryPolicy{MaxAttempts: 20})
			if e != nil || r.Status != postgres.Committed || h.value(t, "tenant", "a") != 51 {
				t.Fatal(e, r)
			}
			evidence(t, map[string]any{"protocol": protocol, "direct": true, "result": r, "value": 51})
		})
	}
}
func TestSchedulerPostgresInvalidPreparation(t *testing.T) {
	h := pgHarness(t)
	plan, program := h.plan(t, false)
	if _, e := Prepare(plan, program, []byte(`{"key":7}`), "tenant", "invalid"); e == nil {
		t.Fatal("invalid input")
	}
	var n int
	if e := h.sql.QueryRowContext(h.ctx, "SELECT count(*) FROM "+h.tab("requests")).Scan(&n); e != nil || n != 0 {
		t.Fatal(e, n)
	}
}
