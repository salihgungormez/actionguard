//go:build postgres

package phase4

import (
	"actionguard.dev/actionguard/catalog"
	"actionguard.dev/actionguard/compiler"
	"actionguard.dev/actionguard/contract"
	"actionguard.dev/actionguard/expr"
	"actionguard.dev/actionguard/postgres"
	"actionguard.dev/actionguard/validation/oracle"
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/lib/pq"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

type Result = postgres.Result
type Bound = postgres.Bound
type Plan = postgres.Plan
type RetryPolicy = postgres.RetryPolicy

const (
	Committed      = postgres.Committed
	Rejected       = postgres.Rejected
	Exhausted      = postgres.Exhausted
	Aborted        = postgres.Aborted
	Unknown        = postgres.Unknown
	Infrastructure = postgres.Infrastructure
)

type harness struct {
	t                 *testing.T
	ctx               context.Context
	owner, runtime    *postgres.DB
	admin, nativePool *sql.DB
	schema, role      string
	def               *catalog.Descriptor
	programs          map[string]*compiler.Program
}

var serial atomic.Uint64

func quote(s string) string {
	if !catalog.Identifier(s) {
		panic("untrusted identifier")
	}
	return `"` + s + `"`
}
func table(s, id string) string { return quote(s) + "." + quote("r_"+id) }
func newHarness(t *testing.T, max string) *harness {
	t.Helper()
	dsn := os.Getenv("ACTIONGUARD_TEST_DSN")
	if dsn == "" {
		t.Fatal("ACTIONGUARD_TEST_DSN required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	t.Cleanup(cancel)
	id := fmt.Sprintf("p4_%d_%d", os.Getpid(), serial.Add(1))
	schema, role := "ag_"+id, "rt_"+id
	admin, e := sql.Open("postgres", dsn)
	if e != nil {
		t.Fatal(e)
	}
	owner, e := postgres.Open(ctx, dsn, schema)
	if e != nil {
		admin.Close()
		t.Fatal(e)
	}
	if _, e = admin.ExecContext(ctx, "CREATE ROLE "+quote(role)+" LOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD 'actionguard_test_only'"); e != nil {
		owner.Close()
		admin.Close()
		t.Fatal(e)
	}
	t.Cleanup(func() {
		clean, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		for _, q := range []string{"DROP SCHEMA IF EXISTS " + quote(schema) + " CASCADE", "REVOKE EXECUTE ON FUNCTION pg_catalog.pg_control_system() FROM " + quote(role), "DROP ROLE " + quote(role)} {
			if _, e := admin.ExecContext(clean, q); e != nil {
				t.Error("cleanup", e)
			}
		}
		owner.Close()
		admin.Close()
	})
	def, e := catalog.New(catalog.Definition{Name: "inkwise", ID: id, Version: "1", Resources: []catalog.Resource{{Name: "credits", ID: "credits", Kind: "counter", KeyArity: 1, Max: max}, {Name: "calendar", ID: "calendar", Kind: "reservations", KeyArity: 1}}})
	if e != nil {
		t.Fatal(e)
	}
	if e = owner.Bootstrap(ctx, def, role); e != nil {
		t.Fatal(e)
	}
	// Supplied dedicated test DSN is keyword syntax. Later keys intentionally select
	// the fixture-owned runtime role; no untrusted SQL values or identifiers.
	runtimeDSN := dsn + " user=" + role + " password=actionguard_test_only"
	runtime, e := postgres.Open(ctx, runtimeDSN, schema)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { runtime.Close() })
	pool, e := sql.Open("postgres", runtimeDSN+" search_path='pg_catalog,pg_temp' timezone=UTC synchronous_commit=on")
	if e != nil {
		t.Fatal(e)
	}
	pool.SetMaxOpenConns(16)
	pool.SetMaxIdleConns(8)
	t.Cleanup(func() { pool.Close() })
	return &harness{t, ctx, owner, runtime, admin, pool, schema, role, def, map[string]*compiler.Program{}}
}
func param(n string) expr.Source { return expr.Source{Op: "param", Name: &n} }
func add() contract.Operation {
	v := param("delta")
	return contract.Operation{Kind: "add_counter", Resource: "credits", Keys: []expr.Source{param("account")}, Delta: &v}
}
func reserve() contract.Operation {
	s, e := param("start"), param("end")
	return contract.Operation{Kind: "reserve_interval", Resource: "calendar", Keys: []expr.Source{param("account")}, Start: &s, End: &e}
}
func (h *harness) plan(name string, ops ...contract.Operation) *Plan {
	used := map[string]bool{}
	for _, o := range ops {
		used[o.Resource] = true
	}
	src := contract.Source{Language: contract.Language, Name: name, Version: "1", Catalog: "inkwise", CatalogVersion: "1", Parameters: []contract.Parameter{{Name: "account", Type: expr.ID}, {Name: "delta", Type: expr.Int}, {Name: "start", Type: expr.Instant}, {Name: "end", Type: expr.Instant}, {Name: "unused", Type: expr.ID}}, Operations: ops}
	for _, r := range h.def.Definition().Resources {
		if !used[r.Name] {
			continue
		}
		src.Resources = append(src.Resources, contract.Resource{Name: r.Name, Kind: r.Kind, KeyArity: 1})
		i := contract.Invariant{Kind: "non_overlapping", Resource: r.Name}
		if r.Kind == "counter" {
			m := r.Max
			i.Kind = "bounded_counter"
			i.Max = &m
		}
		src.Invariants = append(src.Invariants, i)
	}
	raw, _ := json.Marshal(src)
	p, e := h.owner.Register(h.ctx, raw)
	if e != nil {
		h.t.Fatal(e)
	}
	plan, e := h.runtime.Compile(h.ctx, p)
	if e != nil {
		h.t.Fatal(e)
	}
	h.programs[plan.Hash()] = p
	return plan
}
func input(k, d, s, e, u string) []byte {
	if u == "" {
		u = "unused"
	}
	raw, _ := json.Marshal(map[string]string{"account": k, "delta": d, "start": s, "end": e, "unused": u})
	return raw
}
func (h *harness) seed(k string, v int64) {
	if e := h.owner.SeedCounter(h.ctx, "credits", "tenant", []string{k}, v); e != nil {
		h.t.Fatal(e)
	}
}
func oracleKey(s string) []byte {
	b := make([]byte, 8+len(s))
	binary.BigEndian.PutUint32(b, 1)
	binary.BigEndian.PutUint32(b[4:], uint32(len(s)))
	copy(b[8:], s)
	return b
}
func decode(b []byte) (string, error) {
	if len(b) < 8 || binary.BigEndian.Uint32(b) != 1 || int(binary.BigEndian.Uint32(b[4:])) != len(b)-8 {
		return "", errors.New("unexpected wire tuple")
	}
	return string(b[8:]), nil
}
func independentSnapshot(h *harness, bounds map[string]int64) (oracle.State, map[string]string, error) {
	state := oracle.State{Bounds: bounds, Counters: map[string]int64{}, Reservations: []oracle.Range{}}
	receipts := map[string]string{}
	rows, e := h.admin.QueryContext(h.ctx, "SELECT tenant_id,key_tuple,value FROM "+table(h.schema, "credits"))
	if e != nil {
		return state, nil, e
	}
	for rows.Next() {
		var tenant string
		var key []byte
		var value int64
		if e = rows.Scan(&tenant, &key, &value); e != nil {
			rows.Close()
			return state, nil, e
		}
		k, e := decode(key)
		if e != nil {
			rows.Close()
			return state, nil, e
		}
		state.Counters[(oracle.Key{Resource: "credits", Tenant: tenant, Parts: []string{k}}).String()] = value
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return state, nil, e
	}
	rows, e = h.admin.QueryContext(h.ctx, "SELECT tenant_id,key_tuple,request_key,operation_index,lower(during),upper(during) FROM "+table(h.schema, "calendar"))
	if e != nil {
		return state, nil, e
	}
	for rows.Next() {
		var tenant, id string
		var key []byte
		var index int
		var start, end time.Time
		if e = rows.Scan(&tenant, &key, &id, &index, &start, &end); e != nil {
			rows.Close()
			return state, nil, e
		}
		k, e := decode(key)
		if e != nil {
			rows.Close()
			return state, nil, e
		}
		state.Reservations = append(state.Reservations, oracle.Range{Key: oracle.Key{Resource: "calendar", Tenant: tenant, Parts: []string{k}}, ID: id + "/" + strconv.Itoa(index), Start: start.UnixMicro(), End: end.UnixMicro()})
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return state, nil, e
	}
	rows, e = h.admin.QueryContext(h.ctx, "SELECT request_key,status FROM "+quote(h.schema)+".requests")
	if e != nil {
		return state, nil, e
	}
	for rows.Next() {
		var k, s string
		if e = rows.Scan(&k, &s); e != nil {
			rows.Close()
			return state, nil, e
		}
		receipts[k] = s
	}
	e = rows.Err()
	rows.Close()
	return state, receipts, e
}
func (h *harness) oracle() {
	s, _, e := independentSnapshot(h, map[string]int64{"credits": 1000000})
	if e != nil || oracle.Invariants(s).Status != "PASS" {
		h.t.Fatal("independent invariant query", e, s)
	}
}
func assertHygiene(t *testing.T, h *harness) {
	var active int
	if e := h.admin.QueryRowContext(h.ctx, "SELECT count(*) FROM pg_stat_activity WHERE usename=$1 AND xact_start IS NOT NULL", h.role).Scan(&active); e != nil || active != 0 || h.nativePool.Stats().InUse != 0 {
		t.Fatal("resource hygiene", active, e)
	}
}
func rollback(tx *sql.Tx)         { _ = tx.Rollback() }
func rejected(code string) Result { return Result{Status: Rejected, Code: code} }
func errorResult(e error, commit bool) Result {
	r := Result{Status: Infrastructure, Code: "native_error"}
	var p *pq.Error
	if errors.As(e, &p) {
		r.SQLState = string(p.Code)
	}
	if r.SQLState == "40001" || r.SQLState == "40P01" {
		r.Status = Aborted
		r.AutomaticRetryEligible = true
	} else if commit {
		r.Status = Unknown
		r.Code = "commit_outcome_unknown"
	}
	return r
}
func finish(ctx context.Context, tx *sql.Tx, s postgres.Status) Result {
	if e := ctx.Err(); e != nil {
		return errorResult(e, false)
	}
	if e := tx.Commit(); e != nil {
		return errorResult(e, true)
	}
	return Result{Status: s, Code: "acknowledged"}
}
func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
