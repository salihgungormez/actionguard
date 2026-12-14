//go:build postgres && agcalibration

package phase4

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// A controlled SQL experiment, not a substitute for the actual executor trace.
// Explicit phase barriers retain both absence reads before either insertion.
func TestPhase4AdmissionLocks(t *testing.T) {
	for _, populated := range []bool{false, true} {
		t.Run(fmt.Sprint("populated_", populated), func(t *testing.T) {
			h := newHarness(t, "1000000")
			p := h.plan("diagnostic", add())
			h.seed("hot", 500000)
			snap := p.Snapshot()
			insert := "INSERT INTO " + quote(h.schema) + ".requests(tenant_id,request_key,fingerprint,plan_digest,request_identity,plan,contract_digest,catalog_epoch,status) VALUES($1,$2,$3,$4,$5,$6,$7,$8,'accepted')"
			args := func(key string) []any {
				return []any{"tenant", key, "diagnostic-only", p.Hash(), []byte(key), p.Explain(), snap.ContractDigest, snap.Token.Epoch}
			}
			if populated {
				for i := 0; i < 128; i++ {
					if _, e := h.admin.ExecContext(h.ctx, insert, args(fmt.Sprint("seed", i))...); e != nil {
						t.Fatal(e)
					}
				}
				if _, e := h.admin.ExecContext(h.ctx, "ANALYZE "+quote(h.schema)+".requests"); e != nil {
					t.Fatal(e)
				}
			}
			events := []map[string]any{}
			began := time.Now()
			capture := func(phase string) {
				queries := map[string]string{
					"locks":    "SELECT coalesce(json_agg(row_to_json(x)),'[]') FROM (SELECT l.pid,l.locktype,l.mode,l.granted,l.relation,l.page,l.tuple,l.virtualtransaction,l.transactionid FROM pg_locks l WHERE l.pid IN (SELECT pid FROM pg_stat_activity WHERE usename=$1)) x",
					"activity": "SELECT coalesce(json_agg(row_to_json(x)),'[]') FROM (SELECT pid,state,wait_event_type,wait_event,xact_start,query_start,backend_xid,backend_xmin,query FROM pg_stat_activity WHERE usename=$1) x",
				}
				record := map[string]any{"phase": phase, "elapsed_ns": time.Since(began).Nanoseconds()}
				for key, q := range queries {
					var raw []byte
					if e := h.admin.QueryRowContext(h.ctx, q, h.role).Scan(&raw); e != nil {
						t.Fatal(e)
					}
					record[key] = json.RawMessage(raw)
				}
				events = append(events, record)
			}
			lookup := "SELECT fingerprint,status,request_identity,plan,plan_digest,contract_digest,catalog_epoch FROM " + quote(h.schema) + ".requests WHERE tenant_id=$1 AND request_key=$2 FOR UPDATE"
			var explain []byte
			if e := h.nativePool.QueryRowContext(h.ctx, "EXPLAIN (FORMAT JSON) "+lookup, "tenant", "left").Scan(&explain); e != nil {
				t.Fatal(e)
			}
			txs := make([]*sql.Tx, 2)
			starts := make([]time.Time, 2)
			keys := []string{"left", "right"}
			for i := range txs {
				var e error
				starts[i] = time.Now()
				txs[i], e = h.nativePool.BeginTx(h.ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
				if e != nil {
					t.Fatal(e)
				}
				defer txs[i].Rollback()
				var epoch int64
				if e = txs[i].QueryRowContext(h.ctx, "SELECT epoch FROM "+quote(h.schema)+".head WHERE singleton=true FOR SHARE").Scan(&epoch); e != nil {
					t.Fatal(e)
				}
				rows, err := txs[i].QueryContext(h.ctx, lookup, "tenant", keys[i])
				if err != nil {
					t.Fatal(err)
				}
				if rows.Next() {
					t.Fatal("identity must be absent")
				}
				err = rows.Err()
				rows.Close()
				if err != nil {
					t.Fatal(err)
				}
			}
			capture("both_absent_reads_complete")
			for i, tx := range txs {
				_, e := tx.ExecContext(h.ctx, insert, args(keys[i])...)
				r := errorResult(e, false)
				if e == nil {
					r = Result{Status: Committed, Code: "statement_only_not_committed"}
				}
				events = append(events, map[string]any{"phase": "insert", "session": i, "elapsed_ns": time.Since(starts[i]).Nanoseconds(), "result": r})
				capture(fmt.Sprint("after_insert_", i))
			}
			for i, tx := range txs {
				e := tx.Commit()
				r := Result{Status: Committed}
				if e != nil {
					r = errorResult(e, true)
				}
				events = append(events, map[string]any{"phase": "commit", "session": i, "elapsed_ns": time.Since(starts[i]).Nanoseconds(), "result": r})
			}
			capture("transactions_complete")
			var value int64
			if e := h.admin.QueryRowContext(context.Background(), "SELECT value FROM "+table(h.schema, "credits")).Scan(&value); e != nil || value != 500000 {
				t.Fatal("diagnostic changed business state", e, value)
			}
			var relations, scans []byte
			for _, item := range []struct {
				query  string
				target *[]byte
			}{
				{"SELECT coalesce(json_agg(row_to_json(x)),'[]') FROM (SELECT c.oid,c.relname,c.relkind,c.relpages,c.reltuples FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1) x", &relations},
				{"SELECT coalesce(json_agg(row_to_json(x)),'[]') FROM (SELECT relid,relname,seq_scan,idx_scan,n_tup_ins,n_tup_upd FROM pg_stat_user_tables WHERE schemaname=$1) x", &scans},
			} {
				if err := h.admin.QueryRowContext(h.ctx, item.query, h.schema).Scan(item.target); err != nil {
					t.Fatal(err)
				}
			}
			record := map[string]any{"relations": json.RawMessage(relations), "table_access_stats": json.RawMessage(scans), "stats_caution": "PostgreSQL cumulative access statistics may lag; no forced-flush assumption.", "version": "actionguard.admission-lock-diagnostic/v1", "populated": populated, "schema": h.schema, "explain": json.RawMessage(explain), "events": events, "scope": "SERIALIZABLE reduced journal experiment with real schema and role; omits full runtime schema attestation and business receipt stage. No complete SSI topology claim. No isolation specialization. Not performance data."}
			raw, e := json.MarshalIndent(record, "", "  ")
			if e != nil {
				t.Fatal(e)
			}
			dir := os.Getenv("ACTIONGUARD_HISTORY_DIR")
			if dir == "" {
				t.Fatal("history directory required")
			}
			if e = os.MkdirAll(dir, 0700); e != nil {
				t.Fatal(e)
			}
			if e = os.WriteFile(filepath.Join(dir, fmt.Sprint("locks_", populated, ".json")), raw, 0600); e != nil {
				t.Fatal(e)
			}
			assertHygiene(t, h)
		})
	}
}
