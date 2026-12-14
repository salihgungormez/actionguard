//go:build postgres

package testdb

import (
	"actionguard.dev/actionguard/catalog"
	"actionguard.dev/actionguard/contract"
	"actionguard.dev/actionguard/postgres"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"github.com/lib/pq"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
)

var seq atomic.Uint64

type Fixture struct {
	Ctx                         context.Context
	SQL                         *sql.DB
	Owner                       *postgres.DB
	DSN, Schema, Role           string
	Def                         *catalog.Descriptor
	Counter, Appointment, Mixed []byte
}

func New(t *testing.T) *Fixture {
	t.Helper()
	dsn := os.Getenv("ACTIONGUARD_TEST_DSN")
	if dsn == "" {
		t.Fatal("dedicated native PostgreSQL DSN required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	t.Cleanup(cancel)
	id := fmt.Sprintf("core_%d_%d", os.Getpid(), seq.Add(1))
	f := &Fixture{Ctx: ctx, Schema: "ag_" + id, Role: "rt_" + id}
	var e error
	f.SQL, e = sql.Open("postgres", dsn)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = f.SQL.ExecContext(ctx, "CREATE ROLE "+pq.QuoteIdentifier(f.Role)+" LOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD 'core_test_only'"); e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		if f.Owner != nil {
			f.Owner.Close()
		}
		clean, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		for _, q := range []string{"DROP SCHEMA IF EXISTS " + pq.QuoteIdentifier(f.Schema) + " CASCADE", "REVOKE EXECUTE ON FUNCTION pg_catalog.pg_control_system() FROM " + pq.QuoteIdentifier(f.Role), "DROP ROLE " + pq.QuoteIdentifier(f.Role)} {
			if _, e := f.SQL.ExecContext(clean, q); e != nil {
				t.Error(e)
			}
		}
		f.SQL.Close()
	})
	f.Owner, e = postgres.Open(ctx, dsn, f.Schema)
	if e != nil {
		t.Fatal(e)
	}
	f.Def, e = catalog.New(catalog.Definition{Name: "inkwise", ID: id, Version: "1", Resources: []catalog.Resource{{Name: "credits", ID: "credits", Kind: "counter", KeyArity: 1, Max: "1000000"}, {Name: "calendar", ID: "calendar", Kind: "reservations", KeyArity: 1}}})
	if e != nil {
		t.Fatal(e)
	}
	if e = f.Owner.Bootstrap(ctx, f.Def, f.Role); e != nil {
		t.Fatal(e)
	}
	_, file, _, _ := runtime.Caller(0)
	base := filepath.Join(filepath.Dir(file), "../../contracts")
	f.Counter, e = os.ReadFile(filepath.Join(base, "counter.json"))
	if e != nil {
		t.Fatal(e)
	}
	f.Appointment, e = os.ReadFile(filepath.Join(base, "appointment.json"))
	if e != nil {
		t.Fatal(e)
	}
	var c, a contract.Source
	if e = json.Unmarshal(f.Counter, &c); e != nil {
		t.Fatal(e)
	}
	if e = json.Unmarshal(f.Appointment, &a); e != nil {
		t.Fatal(e)
	}
	c.Name = "mixed_core"
	c.Resources = append(c.Resources, a.Resources...)
	c.Parameters = append(c.Parameters, a.Parameters...)
	c.Invariants = append(c.Invariants, a.Invariants...)
	c.Operations = append(c.Operations, a.Operations...)
	f.Mixed, _ = json.Marshal(c)
	for _, src := range [][]byte{f.Counter, f.Appointment, f.Mixed} {
		if _, e = f.Owner.Register(ctx, src); e != nil {
			t.Fatal(e)
		}
	}
	f.DSN = dsn + " user=" + f.Role + " password=core_test_only"
	return f
}
func (f *Fixture) Tab(s string) string {
	return pq.QuoteIdentifier(f.Schema) + "." + pq.QuoteIdentifier(s)
}
func (f *Fixture) Value(t *testing.T, tenant string) int64 {
	t.Helper()
	var v int64
	if e := f.SQL.QueryRowContext(f.Ctx, "SELECT value FROM "+f.Tab("r_credits")+" WHERE tenant_id=$1", tenant).Scan(&v); e != nil {
		t.Fatal(e)
	}
	return v
}
func (f *Fixture) Rows(t *testing.T) map[string][]json.RawMessage {
	t.Helper()
	out, e := f.Snapshot(f.Ctx)
	if e != nil {
		t.Fatal(e)
	}
	return out
}

// Snapshot returns query errors instead of terminating evidence capture during
// cleanup. Its independent raw rowsets survive failed test assertions.
func (f *Fixture) Snapshot(ctx context.Context) (map[string][]json.RawMessage, error) {
	out := map[string][]json.RawMessage{}
	for _, table := range []string{"requests", "r_credits", "r_calendar"} {
		rows, e := f.SQL.QueryContext(ctx, "SELECT row_to_json(r)::text FROM "+f.Tab(table)+" r ORDER BY row_to_json(r)::text")
		if e != nil {
			return out, e
		}
		out[table] = []json.RawMessage{}
		for rows.Next() {
			var s string
			if e = rows.Scan(&s); e != nil {
				rows.Close()
				return out, e
			}
			out[table] = append(out[table], json.RawMessage(s))
		}
		e = rows.Err()
		rows.Close()
		if e != nil {
			return out, e
		}
	}
	return out, nil
}

func Evidence(t *testing.T, v any) {
	t.Helper()
	dir := os.Getenv("ACTIONGUARD_HISTORY_DIR")
	if dir == "" {
		t.Fatal("history directory required")
	}
	if e := os.MkdirAll(dir, 0700); e != nil {
		t.Fatal(e)
	}
	b, e := json.MarshalIndent(v, "", "  ")
	if e != nil {
		t.Fatal(e)
	}
	p := filepath.Join(dir, fmt.Sprintf("%x.json", []byte(t.Name())))
	f, e := os.OpenFile(p, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if e != nil {
		t.Fatal(e)
	}
	_, e = f.Write(b)
	ce := f.Close()
	if e != nil || ce != nil {
		t.Fatal(e, ce)
	}
}
