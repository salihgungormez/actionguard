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
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestRecoveryOwnedRestart(t *testing.T) {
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
	path := filepath.Join(dir, "intent.json")
	var intent struct{ Committed, Accepted string }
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
		src, e := os.ReadFile("../../executor-prelock-v1/examples/valid/counter.json")
		if e != nil {
			t.Fatal(e)
		}
		p, e := owner.Register(ctx, src)
		if e != nil {
			t.Fatal(e)
		}
		db, e := postgres.Open(ctx, dsn+" user="+role, schema)
		if e != nil {
			t.Fatal(e)
		}
		defer db.Close()
		plan, e := db.Compile(ctx, p)
		if e != nil {
			t.Fatal(e)
		}
		for _, v := range []struct {
			key, amount string
			want        postgres.Status
		}{{"committed", "1", postgres.Committed}, {"accepted", "99", postgres.Rejected}} {
			b, e := plan.Bind([]byte(`{"account":"a","amount":"`+v.amount+`"}`), "tenant", v.key)
			if e != nil {
				t.Fatal(e)
			}
			r := db.ExecuteAdmissionV2Prelocked(ctx, b, postgres.RetryPolicy{MaxAttempts: 20})
			if r.Status != v.want {
				t.Fatal(r)
			}
			if v.key == "committed" {
				intent.Committed = b.Fingerprint()
			} else {
				intent.Accepted = b.Fingerprint()
			}
		}
		raw, _ := json.Marshal(intent)
		f, e := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if e != nil {
			t.Fatal(e)
		}
		if _, e = f.Write(raw); e != nil {
			t.Fatal(e)
		}
		if e = f.Sync(); e != nil {
			t.Fatal(e)
		}
		f.Close()
		return
	}
	raw, e := os.ReadFile(path)
	if e != nil {
		t.Fatal(e)
	}
	if e = json.Unmarshal(raw, &intent); e != nil {
		t.Fatal(e)
	}
	db, e := postgres.Open(ctx, dsn+" user="+role, schema)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	w, e := New(db, Config{Workers: 2, MaxQueued: 4, ObservationTimeout: 5 * time.Second})
	if e != nil {
		t.Fatal(e)
	}
	defer w.Close()
	observations := []Observation{}
	for _, v := range []struct {
		key, fp string
		state   State
	}{{"committed", intent.Committed, ConfirmedCommitted}, {"accepted", intent.Accepted, Unknown}} {
		h, e := w.Submit(ctx, Identity{"tenant", v.key, v.fp})
		if e != nil {
			t.Fatal(e)
		}
		o, e := h.Wait(ctx)
		if e != nil || o.State != v.state || o.AutomaticExecutionAllowed {
			t.Fatal(o, e)
		}
		observations = append(observations, o)
	}
	if e = w.Shutdown(ctx); e != nil {
		t.Fatal(e)
	}
	var value int64
	if e = admin.QueryRowContext(ctx, "SELECT value FROM ag_recovery_owned.r_credits").Scan(&value); e != nil || value != 4 {
		t.Fatal("durability/uncommitted rollback", value, e)
	}
	rows, e := admin.QueryContext(ctx, "SELECT row_to_json(r)::text FROM ag_recovery_owned.requests r ORDER BY request_key")
	if e != nil {
		t.Fatal(e)
	}
	records := []json.RawMessage{}
	for rows.Next() {
		var s string
		if e = rows.Scan(&s); e != nil {
			t.Fatal(e)
		}
		records = append(records, json.RawMessage(s))
	}
	rows.Close()
	if len(records) != 2 {
		t.Fatal(records)
	}
	out, _ := json.MarshalIndent(map[string]any{"observations": observations, "value": value, "records": records, "scope": "terminal business receipt + accepted record survive immediate owned PostgreSQL crash; uncommitted native update rolls back"}, "", "  ")
	if e = os.WriteFile(filepath.Join(dir, "observed.json"), out, 0600); e != nil {
		t.Fatal(e)
	}
}
