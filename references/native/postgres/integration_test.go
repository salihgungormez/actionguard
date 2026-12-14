//go:build postgres

package postgres

import (
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"actionguard.dev/actionguard/catalog"
	"actionguard.dev/actionguard/contract"
	"actionguard.dev/actionguard/expr"
	"github.com/lib/pq"
)

var testSerial atomic.Uint64

type harness struct {
	t              *testing.T
	ctx            context.Context
	owner, runtime *DB
	def            *catalog.Descriptor
	role           string
}

func newHarness(t *testing.T, max string, extras ...catalog.Resource) *harness {
	t.Helper()
	dsn := os.Getenv("ACTIONGUARD_TEST_DSN")
	if dsn == "" {
		t.Fatal("ACTIONGUARD_TEST_DSN required; database gate must not silently skip")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	t.Cleanup(cancel)
	suffix := fmt.Sprintf("t_%d_%d", os.Getpid(), testSerial.Add(1))
	schema := "ag_" + suffix
	role := "rt_" + suffix
	owner, e := Open(ctx, dsn, schema)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = owner.pool.ExecContext(ctx, "CREATE ROLE "+quote(role)+" LOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD 'actionguard_test_only'"); e != nil {
		_ = owner.Close()
		t.Fatal("dedicated test migration role requires CREATEROLE and managed-schema privileges:", e)
	}
	t.Cleanup(func() {
		clean, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		_, e := owner.pool.ExecContext(clean, "DROP SCHEMA IF EXISTS "+quote(schema)+" CASCADE")
		if e != nil {
			t.Errorf("schema cleanup: %v", e)
		}
		_, e = owner.pool.ExecContext(clean, "REVOKE EXECUTE ON FUNCTION pg_catalog.pg_control_system() FROM "+quote(role))
		if e != nil {
			t.Errorf("grant cleanup: %v", e)
		}
		_, e = owner.pool.ExecContext(clean, "DROP ROLE "+quote(role))
		if e != nil {
			t.Errorf("role cleanup: %v", e)
		}
		_ = owner.Close()
	})
	resources := []catalog.Resource{{Name: "credits", ID: "credits", Kind: "counter", KeyArity: 1, Max: max}, {Name: "calendar", ID: "calendar", Kind: "reservations", KeyArity: 1}}
	resources = append(resources, extras...)
	def, e := catalog.New(catalog.Definition{Name: "inkwise", ID: suffix, Version: "1", Resources: resources})
	if e != nil {
		t.Fatal(e)
	}
	if e = owner.Bootstrap(ctx, def, role); e != nil {
		t.Fatal("bootstrap:", e)
	}
	cfg, e := pq.NewConfig(dsn)
	if e != nil {
		t.Fatal(e)
	}
	cfg.User = role
	cfg.Password = "actionguard_test_only"
	runtime, e := openConfig(ctx, cfg, schema)
	if e != nil {
		t.Fatal("runtime connection (test instance must permit this local test role):", e)
	}
	t.Cleanup(func() { _ = runtime.Close() })
	return &harness{t, ctx, owner, runtime, def, role}
}
func (h *harness) plan(name string, ops ...contract.Operation) *Plan {
	h.t.Helper()
	src := fixtureSource(h.def, name, ops...)
	b, e := json.Marshal(src)
	if e != nil {
		h.t.Fatal(e)
	}
	p, e := h.owner.Register(h.ctx, b)
	if e != nil {
		h.t.Fatal("register:", e)
	}
	out, e := h.runtime.Compile(h.ctx, p)
	if e != nil {
		h.t.Fatal("compile:", e)
	}
	return out
}
func input(account, delta, start, end, unused string) []byte {
	if start == "" {
		start = "2026-12-09T12:00:00Z"
	}
	if end == "" {
		end = "2026-12-09T13:00:00Z"
	}
	if unused == "" {
		unused = "unused"
	}
	b, _ := json.Marshal(map[string]string{"account": account, "delta": delta, "start": start, "end": end, "unused": unused})
	return b
}
func (h *harness) bound(p *Plan, key, account, delta, start, end string) *Bound {
	h.t.Helper()
	b, e := p.Bind(input(account, delta, start, end, ""), "tenant", key)
	if e != nil {
		h.t.Fatal(e)
	}
	return b
}
func (h *harness) run(b *Bound) Result {
	r := h.runtime.ExecuteAdmissionV2(h.ctx, b, RetryPolicy{MaxAttempts: 12, Backoff: time.Millisecond})
	h.t.Logf("result %s %s %+v", b.key, b.fingerprint, r)
	return r
}
func (h *harness) seed(account string, v int64) {
	h.t.Helper()
	if e := h.owner.SeedCounter(h.ctx, "credits", "tenant", []string{account}, v); e != nil {
		h.t.Fatal(e)
	}
}

// Independent wire projection: deliberately does not call catalog.Tuple.
func oracleKey(s string) []byte {
	b := make([]byte, 8+len(s))
	binary.BigEndian.PutUint32(b, 1)
	binary.BigEndian.PutUint32(b[4:], uint32(len(s)))
	copy(b[8:], s)
	return b
}
func (h *harness) value(account string) int64 {
	h.t.Helper()
	var v int64
	if e := h.owner.pool.QueryRowContext(h.ctx, "SELECT value FROM "+table(h.owner.schema, "credits")+" WHERE tenant_id='tenant' AND key_tuple=$1", oracleKey(account)).Scan(&v); e != nil {
		h.t.Fatal(e)
	}
	return v
}
func (h *harness) oracle() {
	h.t.Helper()
	var bad int
	max := "0"
	for _, r := range h.def.Definition().Resources {
		if r.Name == "credits" {
			max = r.Max
		}
	}
	if e := h.owner.pool.QueryRowContext(h.ctx, "SELECT count(*) FROM "+table(h.owner.schema, "credits")+" WHERE value<0 OR value>$1::bigint", max).Scan(&bad); e != nil || bad != 0 {
		h.t.Fatalf("counter oracle bad=%d err=%v", bad, e)
	}
	tab := table(h.owner.schema, "calendar")
	q := "SELECT count(*) FROM " + tab + " a JOIN " + tab + " b ON a.tenant_id=b.tenant_id AND a.key_tuple=b.key_tuple AND a.ctid<>b.ctid AND a.during && b.during"
	if e := h.owner.pool.QueryRowContext(h.ctx, q).Scan(&bad); e != nil || bad != 0 {
		h.t.Fatalf("overlap oracle bad=%d err=%v", bad, e)
	}
	q = "SELECT count(*) FROM " + tab + " WHERE isempty(during) OR lower_inf(during) OR upper_inf(during) OR NOT isfinite(lower(during)) OR NOT isfinite(upper(during)) OR NOT lower_inc(during) OR upper_inc(during)"
	if e := h.owner.pool.QueryRowContext(h.ctx, q).Scan(&bad); e != nil || bad != 0 {
		h.t.Fatalf("range oracle bad=%d err=%v", bad, e)
	}
}
func requireStatus(t *testing.T, r Result, s Status) {
	t.Helper()
	if r.Status != s {
		t.Fatalf("expected %s, got %+v", s, r)
	}
}
func TestPostgresCounters(t *testing.T) {
	h := newHarness(t, "10")
	p := h.plan("counter", readCounter(), add())
	h.seed("low", 1)
	h.seed("high", 9)
	for _, c := range []struct {
		account, delta string
		want           int64
	}{{"low", "-1", 0}, {"high", "1", 10}} {
		start := make(chan struct{})
		results := make(chan Result, 2)
		for i := 0; i < 2; i++ {
			b := h.bound(p, fmt.Sprintf("%s_%d", c.account, i), c.account, c.delta, "", "")
			go func() { <-start; results <- h.run(b) }()
		}
		close(start)
		a, b := <-results, <-results
		n := 0
		for _, r := range []Result{a, b} {
			if r.Status == Committed {
				n++
			} else if r.Status != Rejected {
				t.Fatal(r)
			}
		}
		if n != 1 || h.value(c.account) != c.want {
			t.Fatalf("invalid concurrent result %d %+v %+v", n, a, b)
		}
	}
	h.seed("duplicate", 5)
	duplicate := h.bound(p, "concurrent_duplicate", "duplicate", "-1", "", "")
	duplicateStart := make(chan struct{})
	duplicateResults := make(chan Result, 2)
	for i := 0; i < 2; i++ {
		go func() { <-duplicateStart; duplicateResults <- h.run(duplicate) }()
	}
	close(duplicateStart)
	committed, replayed := 0, 0
	for i := 0; i < 2; i++ {
		r := <-duplicateResults
		switch r.Status {
		case Committed:
			committed++
		case Replayed:
			replayed++
		default:
			t.Fatal(r)
		}
	}
	if committed != 1 || replayed != 1 || h.value("duplicate") != 4 {
		t.Fatal("concurrent same-key effect was not deduplicated")
	}
	requireStatus(t, h.run(h.bound(p, "missing", "absent", "1", "", "")), Rejected)
	h.seed("same", 5)
	b := h.bound(p, "same_key", "same", "-1", "", "")
	requireStatus(t, h.run(b), Committed)
	requireStatus(t, h.run(b), Replayed)
	if h.value("same") != 4 {
		t.Fatal("duplicate effect")
	}
	changed, e := p.Bind(input("same", "-2", "", "", "changed_unused"), "tenant", "same_key")
	if e != nil {
		t.Fatal(e)
	}
	requireStatus(t, h.run(changed), Rejected)
	onlyUnused, e := p.Bind(input("same", "-1", "", "", "changed_unused"), "tenant", "same_key")
	if e != nil {
		t.Fatal(e)
	}
	requireStatus(t, h.run(onlyUnused), Rejected)
	h.oracle()
}
func TestPostgresNumericEdgesAndOrder(t *testing.T) {
	for _, max := range []string{"0", "9223372036854775807"} {
		t.Run(max, func(t *testing.T) {
			h := newHarness(t, max)
			p := h.plan("edges", add())
			h.seed("a", 0)
			if max == "0" {
				requireStatus(t, h.run(h.bound(p, "zero", "a", "0", "", "")), Committed)
				requireStatus(t, h.run(h.bound(p, "one", "a", "1", "", "")), Rejected)
			} else {
				requireStatus(t, h.run(h.bound(p, "max", "a", max, "", "")), Committed)
				requireStatus(t, h.run(h.bound(p, "overflow", "a", "1", "", "")), Rejected)
				requireStatus(t, h.run(h.bound(p, "underflow", "a", strconv.FormatInt(math.MinInt64, 10), "", "")), Rejected)
				if h.value("a") != math.MaxInt64 {
					t.Fatal("numeric boundary changed")
				}
			}
			h.oracle()
		})
	}
	h := newHarness(t, "10")
	h.seed("a", 0)
	first := add()
	neg := "-1"
	pos := "1"
	first.Delta = &expr.Source{Op: "literal", Type: expr.Int, Value: &neg}
	last := add()
	last.Delta = &expr.Source{Op: "literal", Type: expr.Int, Value: &pos}
	p := h.plan("ordered", first, last)
	requireStatus(t, h.run(h.bound(p, "order", "a", "0", "", "")), Rejected)
	if h.value("a") != 0 {
		t.Fatal("invalid prefix committed")
	}
	first, last = last, first
	p = h.plan("ordered_valid", first, last)
	requireStatus(t, h.run(h.bound(p, "valid_order", "a", "0", "", "")), Committed)
	if h.value("a") != 0 {
		t.Fatal("own writes not observed")
	}
}
func TestPostgresReservationsAndAtomicity(t *testing.T) {
	h := newHarness(t, "10")
	p := h.plan("reserve", readReservations(), reserve())
	start := make(chan struct{})
	out := make(chan Result, 2)
	for i := 0; i < 2; i++ {
		b := h.bound(p, fmt.Sprintf("overlap_%d", i), "artist", "0", "", "")
		go func() { <-start; out <- h.run(b) }()
	}
	close(start)
	a, b := <-out, <-out
	n := 0
	for _, r := range []Result{a, b} {
		if r.Status == Committed {
			n++
		} else if r.Status != Rejected {
			t.Fatal(r)
		}
	}
	if n != 1 {
		t.Fatal(a, b)
	}
	requireStatus(t, h.run(h.bound(p, "adjacent", "artist", "0", "2026-12-09T13:00:00Z", "2026-12-09T14:00:00Z")), Committed)
	requireStatus(t, h.run(h.bound(p, "independent", "other", "0", "", "")), Committed)
	h.seed("artist", 5)
	multi := h.plan("multi", add(), reserve())
	r := h.run(h.bound(multi, "rollback", "artist", "-1", "", ""))
	requireStatus(t, r, Rejected)
	if h.value("artist") != 5 {
		t.Fatal("debit prefix escaped rollback")
	}
	var status string
	if e := h.owner.pool.QueryRowContext(h.ctx, "SELECT status FROM "+qualified(h.owner.schema, "requests")+" WHERE request_key='rollback'").Scan(&status); e != nil || status != "accepted" {
		t.Fatal(status, e)
	}
	requireStatus(t, h.run(h.bound(multi, "multi_success", "artist", "-1", "2026-12-09T14:00:00Z", "2026-12-09T15:00:00Z")), Committed)
	if h.value("artist") != 4 {
		t.Fatal("multi-resource effects missing")
	}
	h.oracle()
}
func TestPostgresCatalogAndDrift(t *testing.T) {
	h := newHarness(t, "10")
	p := h.plan("counter", add())
	h.seed("a", 5)
	b := h.bound(p, "prior", "a", "-1", "", "")
	requireStatus(t, h.run(b), Committed)
	next := h.def.Definition()
	next.Version = "2"
	for i := range next.Resources {
		if next.Resources[i].Kind == "counter" {
			next.Resources[i].Max = "3"
		}
	}
	bad, _ := catalog.New(next)
	if e := h.owner.ChangeCatalog(h.ctx, 1, bad); e == nil {
		t.Fatal("invalid bound activation accepted")
	}
	var epoch int64
	if e := h.owner.pool.QueryRowContext(h.ctx, "SELECT epoch FROM "+qualified(h.owner.schema, "head")).Scan(&epoch); e != nil || epoch != 1 {
		t.Fatal(epoch, e)
	}
	next = h.def.Definition()
	next.Version = "2"
	good, _ := catalog.New(next)
	if e := h.owner.ChangeCatalog(h.ctx, 1, good); e != nil {
		t.Fatal(e)
	}
	requireStatus(t, h.run(h.bound(p, "stale", "a", "-1", "", "")), Stale)
	requireStatus(t, h.run(b), Replayed)
	if h.value("a") != 4 {
		t.Fatal("stale effect")
	}
	requireStatus(t, h.runtime.Reconcile(h.ctx, "tenant", "prior", b.Fingerprint()), Replayed)
	// A fresh current plan is required for new work.
	h.def = good
	p = h.plan("counter_v2", add())
	if _, e := h.owner.pool.ExecContext(h.ctx, "ALTER TABLE "+table(h.owner.schema, "credits")+" DROP CONSTRAINT "+quote(constraint("credits", "bounds"))); e != nil {
		t.Fatal(e)
	}
	r := h.run(h.bound(p, "drift", "a", "1", "", ""))
	requireStatus(t, r, Infrastructure)
	if h.value("a") != 4 {
		t.Fatal("schema drift allowed writes")
	}
}
func TestPostgresUnauthorizedWriter(t *testing.T) {
	h := newHarness(t, "10")
	h.seed("a", 1)
	for _, q := range []string{"DELETE FROM " + table(h.owner.schema, "credits"), "TRUNCATE " + table(h.owner.schema, "credits"), "ALTER TABLE " + table(h.owner.schema, "credits") + " ADD COLUMN surprise integer"} {
		if _, e := h.runtime.pool.ExecContext(h.ctx, q); e == nil {
			t.Fatal("unsupported runtime privilege", q)
		}
	}
	// Runtime UPDATE is intentionally trusted executor authority, not agent access.
	if h.value("a") != 1 {
		t.Fatal("unauthorized mutation")
	}
}
func TestPostgresSeededWorkload(t *testing.T) {
	const seed int64 = 20261209
	h := newHarness(t, "20")
	p := h.plan("random_counter", add())
	for i := 0; i < 4; i++ {
		h.seed(fmt.Sprintf("a%d", i), 10)
	}
	capturedInitial, _, captureErr := independentSnapshot(h, map[string]int64{"credits": 20})
	if captureErr != nil {
		t.Fatal(captureErr)
	}
	type item struct {
		ID      int
		Account string
		Delta   int64
		Result  Result
	}
	rng := rand.New(rand.NewSource(seed))
	jobs := make(chan item, 80)
	var history []item
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i := 0; i < 80; i++ {
		jobs <- item{ID: i, Account: fmt.Sprintf("a%d", rng.Intn(4)), Delta: []int64{-3, -1, 1, 3}[rng.Intn(4)]}
	}
	close(jobs)
	for worker := 0; worker < 4; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for x := range jobs {
				b, e := p.Bind(input(x.Account, strconv.FormatInt(x.Delta, 10), "", "", ""), "tenant", fmt.Sprintf("r_%d", x.ID))
				if e != nil {
					panic(e)
				}
				x.Result = h.runtime.ExecuteAdmissionV2(h.ctx, b, RetryPolicy{MaxAttempts: 20, Backoff: time.Millisecond})
				mu.Lock()
				history = append(history, x)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	capturedFinal, capturedReceipts, captureErr := independentSnapshot(h, map[string]int64{"credits": 20})
	if captureErr != nil {
		t.Fatal(captureErr)
	}
	faultEvidence(t, map[string]any{"scenario": "seeded_counter_complete_history", "seed": seed, "initial": capturedInitial, "history": history, "final": capturedFinal, "receipts": capturedReceipts})
	expected := map[string]int64{"a0": 10, "a1": 10, "a2": 10, "a3": 10}
	for _, x := range history {
		raw, _ := json.Marshal(x)
		t.Logf("seed=%d history=%s", seed, raw)
		switch x.Result.Status {
		case Committed:
			expected[x.Account] += x.Delta
		case Rejected, Exhausted:
		default:
			t.Fatalf("unexpected randomized outcome %+v", x)
		}
	}
	for a, v := range expected {
		if got := h.value(a); got != v {
			t.Fatalf("reference total %s=%d actual=%d", a, v, got)
		}
	}
	h.oracle()
}

// Ensure the error classifier sees actual PostgreSQL SQLSTATEs, not mocks.
func TestPostgresSerializationAndDeadlock(t *testing.T) {
	h := newHarness(t, "10")
	h.seed("a", 1)
	h.seed("b", 1)
	tab := table(h.owner.schema, "credits")
	key := oracleKey("a")
	a, e := h.owner.begin(h.ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer rollback(a)
	b, e := h.owner.begin(h.ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer rollback(b)
	for _, tx := range []*sql.Tx{a, b} {
		var n int64
		if e = tx.QueryRowContext(h.ctx, "SELECT value FROM "+tab+" WHERE key_tuple=$1", key).Scan(&n); e != nil {
			t.Fatal(e)
		}
	}
	if _, e = a.ExecContext(h.ctx, "UPDATE "+tab+" SET value=value+1 WHERE key_tuple=$1", key); e != nil {
		t.Fatal(e)
	}
	if e = a.Commit(); e != nil {
		t.Fatal(e)
	}
	_, e = b.ExecContext(h.ctx, "UPDATE "+tab+" SET value=value+1 WHERE key_tuple=$1", key)
	if r := errorResult(e, false); e == nil || r.SQLState != "40001" || r.Status != Aborted {
		t.Fatalf("serialization error=%v result=%+v", e, r)
	}
	rollback(b)
	// Deliberately invert native locks. Production prelocks use canonical order.
	a, e = h.owner.begin(h.ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer rollback(a)
	b, e = h.owner.begin(h.ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer rollback(b)
	lock := func(tx *sql.Tx, key string) error {
		_, e := tx.ExecContext(h.ctx, "SELECT value FROM "+tab+" WHERE key_tuple=$1 FOR UPDATE", oracleKey(key))
		return e
	}
	if e = lock(a, "a"); e != nil {
		t.Fatal(e)
	}
	if e = lock(b, "b"); e != nil {
		t.Fatal(e)
	}
	out := make(chan error, 2)
	go func() { e := lock(a, "b"); rollback(a); out <- e }()
	go func() { e := lock(b, "a"); rollback(b); out <- e }()
	e1, e2 := <-out, <-out
	count := 0
	for _, e := range []error{e1, e2} {
		if e != nil {
			var pe *pq.Error
			if !errors.As(e, &pe) || pe.Code != "40P01" || errorResult(e, false).Status != Aborted {
				t.Fatal(e)
			}
			count++
		}
	}
	if count != 1 {
		t.Fatalf("deadlock victims=%d", count)
	}
	if h.value("a") != 2 || h.value("b") != 1 {
		t.Fatal("deadlock/abort changed state")
	}
}

func TestPostgresMultipleResourcesAndNativeConstraints(t *testing.T) {
	h := newHarness(t, "10", catalog.Resource{Name: "other_counter", ID: "other_counter", Kind: "counter", KeyArity: 2, Max: "99"}, catalog.Resource{Name: "other_calendar", ID: "other_calendar", Kind: "reservations", KeyArity: 2})
	h.seed("a", 5)
	h.seed("b", 0)
	first, second := add(), add()
	key := "b"
	second.Keys = []expr.Source{{Op: "literal", Type: expr.ID, Value: &key}}
	p := h.plan("two_counters", first, second)
	requireStatus(t, h.run(h.bound(p, "two_counters", "a", "-1", "", "")), Rejected)
	if h.value("a") != 5 || h.value("b") != 0 {
		t.Fatal("multiple row atomicity")
	}
	tab := table(h.owner.schema, "calendar")
	invalid := []string{"empty", "(,)", "[2026-12-09 12:00:00+00,2026-12-09 13:00:00+00]", "[2026-12-09 12:00:00+00,infinity)"}
	for i, span := range invalid {
		_, e := h.owner.pool.ExecContext(h.ctx, "INSERT INTO "+tab+"(tenant_id,key_tuple,request_key,operation_index,during) VALUES('tenant',$1,$2,0,$3::text::tstzrange)", oracleKey("bad"), fmt.Sprintf("invalid_%d", i), span)
		var pe *pq.Error
		if !errors.As(e, &pe) || pe.Code != "23514" {
			t.Fatalf("expected actual CHECK rejection for %q: %v", span, e)
		}
	}
	h.oracle()
}

// Hand-written domain-only SSI control: no frontend, catalog admission, receipt,
// or performance claim. This is deliberately a smaller safety boundary.
func TestPostgresNativeSSIDomainBaseline(t *testing.T) {
	h := newHarness(t, "10")
	h.seed("a", 1)
	tx, e := h.owner.begin(h.ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer rollback(tx)
	var value int64
	e = tx.QueryRowContext(h.ctx, "UPDATE "+table(h.owner.schema, "credits")+" SET value=CASE WHEN value::numeric+$1::bigint::numeric BETWEEN 0 AND 10 THEN (value::numeric+$1::bigint::numeric)::bigint ELSE value END WHERE tenant_id=$2 AND key_tuple=$3 AND value::numeric+$1::bigint::numeric BETWEEN 0 AND 10 RETURNING value", int64(-1), "tenant", oracleKey("a")).Scan(&value)
	if e != nil || value != 0 {
		t.Fatal(value, e)
	}
	if e = tx.Commit(); e != nil {
		t.Fatal(e)
	}
	if h.value("a") != 0 {
		t.Fatal("native SSI state")
	}
	h.oracle()
}

func TestPostgresServerIdentity(t *testing.T) {
	h := newHarness(t, "10")
	var version, zone, sync string
	if e := h.owner.pool.QueryRowContext(h.ctx, "SELECT version(),current_setting('TimeZone'),current_setting('synchronous_commit')").Scan(&version, &zone, &sync); e != nil {
		t.Fatal(e)
	}
	t.Logf("server=%s timezone=%s synchronous_commit=%s seed=20261209", version, zone, sync)
	if zone != "UTC" || sync != "on" {
		t.Fatal("session assumptions not established")
	}
}
