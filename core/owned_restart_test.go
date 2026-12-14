//go:build postgres

package core

import (
	"actionguard.dev/actionguard/catalog"
	"actionguard.dev/actionguard/postgres"
	"actionguard.dev/experimental-core/intent"
	"context"
	"database/sql"
	"encoding/json"
	"github.com/lib/pq"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestCoreOwnedRestart(t *testing.T) {
	mode := os.Getenv("AG_RECOVERY_OWNED_MODE")
	if mode != "prepare" && mode != "observe" {
		t.Fatal("owned runner required")
	}
	dir := os.Getenv("AG_RECOVERY_OWNED_DIR")
	marker, e := os.ReadFile(filepath.Join(dir, "OWNED.json"))
	if e != nil {
		t.Fatal(e)
	}
	var own struct {
		Nonce, Data, Socket string
		Ownership           string `json:"ownership"`
		SharedInstance      *bool  `json:"shared_instance"`
	}
	if e = json.Unmarshal(marker, &own); e != nil || own.Nonce == "" {
		t.Fatal(e)
	}
	rootReal, re := filepath.EvalSymlinks(dir)
	tempReal, te := filepath.EvalSymlinks("/tmp")
	if re != nil || te != nil || !filepath.IsAbs(dir) || filepath.Dir(rootReal) != tempReal || !strings.HasPrefix(filepath.Base(rootReal), "agrec_") || own.Ownership != "OWNED_DISPOSABLE" || own.SharedInstance == nil || *own.SharedInstance || !regexp.MustCompile(`^agrec_[a-f0-9]{20}$`).MatchString(own.Nonce) {
		t.Fatal("not an owned disposable fixture")
	}
	if filepath.Clean(own.Data) != filepath.Join(filepath.Clean(dir), "data") || filepath.Clean(own.Socket) != filepath.Join(filepath.Clean(dir), "socket") {
		t.Fatal("marker paths are not exact owned children")
	}
	for _, path := range []string{dir, own.Data, own.Socket, filepath.Join(dir, "OWNED.json")} {
		info, err := os.Lstat(path)
		if err != nil || info.Mode()&os.ModeSymlink != 0 {
			t.Fatal("owned path missing/symlink", path, err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dsn := os.Getenv("ACTIONGUARD_TEST_DSN")
	admin, e := sql.Open("postgres", dsn)
	if e != nil {
		t.Fatal(e)
	}
	defer admin.Close()
	var actualData, cluster string
	if e = admin.QueryRowContext(ctx, "SELECT current_setting('data_directory'),current_setting('cluster_name')").Scan(&actualData, &cluster); e != nil {
		t.Fatal(e)
	}
	actualReal, ae := filepath.EvalSymlinks(actualData)
	ownedReal, oe := filepath.EvalSymlinks(own.Data)
	if ae != nil || oe != nil || actualReal != ownedReal || cluster != own.Nonce {
		t.Fatal("database is not owned disposable target")
	}
	const schema = "ag_recovery_owned"
	const role = "ag_recovery_runtime"

	store, e := intent.New(filepath.Join(dir, "durable-intentions"), 16)
	if e != nil {
		t.Fatal(e)
	}
	cfg := Config{DSN: dsn + " user=" + role, Schema: schema, Admission: postgres.AdmissionV2, Policy: Direct, Workers: 4, Capacity: 16, Retry: postgres.RetryPolicy{MaxAttempts: 20}, Store: store}
	if mode == "prepare" {
		if _, e = admin.ExecContext(ctx, "CREATE ROLE "+pq.QuoteIdentifier(role)+" LOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS"); e != nil {
			t.Fatal(e)
		}
		owner, e := postgres.Open(ctx, dsn, schema)
		if e != nil {
			t.Fatal(e)
		}
		defer owner.Close()
		d, e := catalog.New(catalog.Definition{Name: "inkwise", ID: "recovery_owned", Version: "1", Resources: []catalog.Resource{{Name: "credits", ID: "credits", Kind: "counter", KeyArity: 1, Max: "1000000"}}})
		if e != nil {
			t.Fatal(e)
		}
		if e = owner.Bootstrap(ctx, d, role); e != nil {
			t.Fatal(e)
		}
		if e = owner.SeedCounter(ctx, "credits", "tenant", []string{"a"}, 5); e != nil {
			t.Fatal(e)
		}
		src, e := os.ReadFile("../contracts/counter.json")
		if e != nil {
			t.Fatal(e)
		}
		if _, e = owner.Register(ctx, src); e != nil {
			t.Fatal(e)
		}
		h, e := Open(ctx, cfg)
		if e != nil {
			t.Fatal(e)
		}
		defer closeCore(t, h)
		digest, e := h.Compile(ctx, src)
		if e != nil {
			t.Fatal(e)
		}
		for _, v := range []struct {
			key, amount string
			want        postgres.Status
		}{{"committed", "1", postgres.Committed}, {"accepted", "99", postgres.Rejected}} {
			r, e := h.Bind(ctx, digest, []byte(`{"account":"a","amount":"`+v.amount+`"}`), "tenant", v.key)
			if e != nil {
				t.Fatal(e)
			}
			out, e := h.Execute(ctx, r)
			if e != nil || out.Status != v.want {
				t.Fatal(out, e)
			}
		}
		saved, cursor, e := store.Page("", 16)
		if e != nil || cursor != "" || len(saved) != 2 {
			t.Fatal(saved, cursor, e)
		}
		return
	}
	h, e := Open(ctx, cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer closeCore(t, h)
	saved, cursor, e := store.Page("", 16)
	if e != nil || cursor != "" || len(saved) != 2 {
		t.Fatal(saved, cursor, e)
	}
	observations := []postgres.Result{}
	for _, record := range saved {
		out, e := h.Observe(ctx, record.Tenant, record.Key, record.Fingerprint)
		want := postgres.Unknown
		if record.Key == "committed" {
			want = postgres.Replayed
		}
		if e != nil || out.Status != want {
			t.Fatal(out, e)
		}
		observations = append(observations, out)
	}
	var value int64
	if e = admin.QueryRowContext(ctx, "SELECT value FROM ag_recovery_owned.r_credits").Scan(&value); e != nil || value != 4 {
		t.Fatal("durability/rollback", value, e)
	}
	rows, e := admin.QueryContext(ctx, "SELECT row_to_json(r)::text FROM ag_recovery_owned.requests r ORDER BY request_key")
	if e != nil {
		t.Fatal(e)
	}
	records := []json.RawMessage{}
	for rows.Next() {
		var v string
		if e = rows.Scan(&v); e != nil {
			rows.Close()
			t.Fatal(e)
		}
		records = append(records, json.RawMessage(v))
	}
	e = rows.Err()
	rows.Close()
	if e != nil || len(records) != 2 {
		t.Fatal(records, e)
	}
	raw, e := json.MarshalIndent(map[string]any{"durable_intentions": saved, "observations": observations, "value": value, "records": records, "scope": "core observer after owned PostgreSQL immediate crash; no autoexecute"}, "", "  ")
	if e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(filepath.Join(dir, "observed.json"), raw, 0600); e != nil {
		t.Fatal(e)
	}
}
