//go:build postgres

package adaptive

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
	t.Cleanup(func() { captureAdaptiveRows(t, h) })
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
func captureAdaptiveRows(t *testing.T, h *pgFixture) {
	t.Helper()
	dir := os.Getenv("ACTIONGUARD_HISTORY_DIR")
	if dir == "" {
		t.Fatal("history directory required")
	}
	raw, e := json.Marshal(map[string]any{"rows": captureRows(t, h), "failed": t.Failed()})
	if e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(filepath.Join(dir, strings.ReplaceAll(t.Name(), "/", "_")+"-rows.json"), raw, 0600); e != nil {
		t.Fatal(e)
	}
}
