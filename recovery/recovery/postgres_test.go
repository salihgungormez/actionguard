//go:build postgres

package recovery

import (
	"actionguard.dev/actionguard/catalog"
	"actionguard.dev/actionguard/postgres"
	"context"
	"database/sql"
	"encoding/json"
	"github.com/lib/pq"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestRecoveryPostgresObservation(t *testing.T) {
	dsn := os.Getenv("ACTIONGUARD_TEST_DSN")
	if dsn == "" {
		t.Fatal("real PostgreSQL DSN required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	catalogID, schema, role := recoveryFixtureNames(os.Getpid())
	admin, e := sql.Open("postgres", dsn)
	if e != nil {
		t.Fatal(e)
	}
	defer admin.Close()
	if _, e = admin.ExecContext(ctx, "CREATE ROLE "+pq.QuoteIdentifier(role)+" LOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD 'recovery_test_only'"); e != nil {
		t.Fatal(e)
	}
	defer func() {
		clean, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		for _, q := range []string{"DROP SCHEMA IF EXISTS " + pq.QuoteIdentifier(schema) + " CASCADE", "REVOKE EXECUTE ON FUNCTION pg_catalog.pg_control_system() FROM " + pq.QuoteIdentifier(role), "DROP ROLE " + pq.QuoteIdentifier(role)} {
			if _, e := admin.ExecContext(clean, q); e != nil {
				t.Error(e)
			}
		}
	}()
	owner, e := postgres.Open(ctx, dsn, schema)
	if e != nil {
		t.Fatal(e)
	}
	defer owner.Close()
	def, e := catalog.New(catalog.Definition{Name: "inkwise", ID: catalogID, Version: "1", Resources: []catalog.Resource{{Name: "credits", ID: "credits", Kind: "counter", KeyArity: 1, Max: "1000000"}}})
	if e != nil {
		t.Fatal(e)
	}
	if e = owner.Bootstrap(ctx, def, role); e != nil {
		t.Fatal(e)
	}
	if e = owner.SeedCounter(ctx, "credits", "tenant", []string{"a"}, 5); e != nil {
		t.Fatal(e)
	}
	source, e := os.ReadFile("../../executor-prelock-v1/examples/valid/counter.json")
	if e != nil {
		t.Fatal(e)
	}
	program, e := owner.Register(ctx, source)
	if e != nil {
		t.Fatal(e)
	}
	db, e := postgres.Open(ctx, dsn+" user="+role+" password=recovery_test_only", schema)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	plan, e := db.Compile(ctx, program)
	if e != nil {
		t.Fatal(e)
	}
	bind := func(key, amount string) *postgres.Bound {
		b, e := plan.Bind([]byte(`{"account":"a","amount":"`+amount+`"}`), "tenant", key)
		if e != nil {
			t.Fatal(e)
		}
		return b
	}
	committed := bind("committed", "1")
	if r := db.ExecuteAdmissionV2Prelocked(ctx, committed, postgres.RetryPolicy{MaxAttempts: 20}); r.Status != postgres.Committed {
		t.Fatal(r)
	}
	accepted := bind("accepted", "99")
	if r := db.ExecuteAdmissionV2Prelocked(ctx, accepted, postgres.RetryPolicy{MaxAttempts: 20}); r.Status != postgres.Rejected {
		t.Fatal(r)
	}
	worker, e := New(db, Config{Workers: 4, MaxQueued: 32, ObservationTimeout: 5 * time.Second})
	if e != nil {
		t.Fatal(e)
	}
	defer worker.Close()
	type result struct {
		ID          Identity
		Observation Observation
	}
	out := make([]result, 18)
	ids := []Identity{{"tenant", "missing", "sha256:" + strings.Repeat("a", 64)}, {"tenant", "accepted", accepted.Fingerprint()}}
	for i := 0; i < 16; i++ {
		ids = append(ids, Identity{"tenant", "committed", committed.Fingerprint()})
	}
	var wg sync.WaitGroup
	for i, id := range ids {
		wg.Add(1)
		go func(i int, id Identity) {
			defer wg.Done()
			h, e := worker.Submit(ctx, id)
			if e != nil {
				t.Error(e)
				return
			}
			o, e := h.Wait(ctx)
			if e != nil {
				t.Error(e)
			}
			out[i] = result{id, o}
		}(i, id)
	}
	wg.Wait()
	for i, r := range out {
		want := ConfirmedCommitted
		if i < 2 {
			want = Unknown
		}
		if r.Observation.State != want || r.Observation.AutomaticExecutionAllowed {
			t.Fatal(i, r)
		}
	}
	if e = worker.Shutdown(ctx); e != nil {
		t.Fatal(e)
	}
	rows, e := admin.QueryContext(ctx, "SELECT tenant_id,request_key,status,fingerprint FROM "+pq.QuoteIdentifier(schema)+".requests ORDER BY request_key")
	if e != nil {
		t.Fatal(e)
	}
	defer rows.Close()
	records := []map[string]string{}
	for rows.Next() {
		var tenant, key, st, fp string
		if e = rows.Scan(&tenant, &key, &st, &fp); e != nil {
			t.Fatal(e)
		}
		records = append(records, map[string]string{"tenant": tenant, "key": key, "status": st, "fingerprint": fp})
		if (key == "committed" && st != "committed") || (key == "accepted" && st != "accepted") {
			t.Fatal("receipt state changed", key, st)
		}
	}
	if e = rows.Err(); e != nil {
		t.Fatal(e)
	}
	if len(records) != 2 {
		t.Fatal(records)
	}
	var value int64
	if e = admin.QueryRowContext(ctx, "SELECT value FROM "+pq.QuoteIdentifier(schema)+".r_credits").Scan(&value); e != nil || value != 4 {
		t.Fatal("observation mutated business state", value, e)
	}
	dir := os.Getenv("ACTIONGUARD_HISTORY_DIR")
	if dir == "" {
		t.Fatal("history directory required")
	}
	raw, _ := json.MarshalIndent(map[string]any{"observations": out, "records": records, "value": value, "snapshot": worker.Snapshot()}, "", "  ")
	if e = os.WriteFile(filepath.Join(dir, "recovery-native.json"), raw, 0600); e != nil {
		t.Fatal(e)
	}
}
