//go:build postgres

package postgres

import (
	"actionguard.dev/actionguard/catalog"
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"actionguard.dev/actionguard/contract"
	"actionguard.dev/actionguard/expr"
	"actionguard.dev/actionguard/validation/oracle"
)

type campaign struct {
	CatalogBefore     int64           `json:"catalog_epoch_before"`
	CatalogAfter      int64           `json:"catalog_epoch_after"`
	CatalogInvocation uint64          `json:"catalog_invocation,omitempty"`
	CatalogCompletion uint64          `json:"catalog_completion,omitempty"`
	Version           string          `json:"version"`
	Seed              int64           `json:"seed"`
	Clients           int             `json:"clients"`
	PoolLimit         int             `json:"pool_limit"`
	Initial           oracle.State    `json:"initial"`
	History           []oracle.Record `json:"history"`
	Final             oracle.State    `json:"final"`
	Checks            []oracle.Check  `json:"checks"`
}

func saveCampaign(t *testing.T, c campaign) {
	t.Helper()
	b, e := json.MarshalIndent(c, "", "  ")
	if e != nil {
		t.Fatal(e)
	}
	dir := os.Getenv("ACTIONGUARD_HISTORY_DIR")
	if dir == "" {
		t.Fatal("ACTIONGUARD_HISTORY_DIR required for Phase 2C evidence")
	}
	if e = os.MkdirAll(dir, 0700); e != nil {
		t.Fatal(e)
	}
	name := strings.NewReplacer("/", "_", " ", "_").Replace(t.Name()) + ".json"
	if e = os.WriteFile(filepath.Join(dir, name), append(b, '\n'), 0600); e != nil {
		t.Fatal(e)
	}
	t.Logf("history=%s seed=%d clients=%d", name, c.Seed, c.Clients)
}
func independentTuple(b []byte) ([]string, error) {
	if len(b) < 4 {
		return nil, fmt.Errorf("short tuple")
	}
	n := binary.BigEndian.Uint32(b)
	b = b[4:]
	if n < 1 || n > 4 {
		return nil, fmt.Errorf("tuple arity")
	}
	out := []string{}
	for i := uint32(0); i < n; i++ {
		if len(b) < 4 {
			return nil, fmt.Errorf("short length")
		}
		size := binary.BigEndian.Uint32(b)
		b = b[4:]
		if size < 1 || size > 128 || uint32(len(b)) < size {
			return nil, fmt.Errorf("invalid component")
		}
		out = append(out, string(b[:size]))
		b = b[size:]
	}
	if len(b) != 0 {
		return nil, fmt.Errorf("tuple suffix")
	}
	return out, nil
}

// Snapshot uses fresh independent SQL, not mutation helpers. Locking receipts
// waits for an unresolved prior holder before subsequent READ COMMITTED queries.
// This observer isolation is not a change to SERIALIZABLE action execution.
func independentSnapshot(h *harness, bounds map[string]int64) (oracle.State, map[string]string, error) {
	tx, e := h.owner.pool.BeginTx(h.ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if e != nil {
		return oracle.State{}, nil, e
	}
	defer rollback(tx)
	receipts := map[string]string{}
	rows, e := tx.QueryContext(h.ctx, "SELECT request_key,status FROM "+qualified(h.owner.schema, "requests")+" ORDER BY request_key FOR UPDATE")
	if e != nil {
		return oracle.State{}, nil, e
	}
	for rows.Next() {
		var k, status string
		if e = rows.Scan(&k, &status); e != nil {
			_ = rows.Close()
			return oracle.State{}, nil, e
		}
		receipts[k] = status
	}
	e = rows.Err()
	_ = rows.Close()
	if e != nil {
		return oracle.State{}, nil, e
	}
	state := oracle.State{Bounds: bounds, Counters: map[string]int64{}, Reservations: []oracle.Range{}}
	rows, e = tx.QueryContext(h.ctx, "SELECT tenant_id,key_tuple,value FROM "+table(h.owner.schema, "credits"))
	if e != nil {
		return state, nil, e
	}
	for rows.Next() {
		var tenant string
		var tuple []byte
		var value int64
		if e = rows.Scan(&tenant, &tuple, &value); e != nil {
			_ = rows.Close()
			return state, nil, e
		}
		parts, err := independentTuple(tuple)
		if err != nil {
			_ = rows.Close()
			return state, nil, err
		}
		state.Counters[(oracle.Key{Resource: "credits", Tenant: tenant, Parts: parts}).String()] = value
	}
	e = rows.Err()
	_ = rows.Close()
	if e != nil {
		return state, nil, e
	}
	rows, e = tx.QueryContext(h.ctx, "SELECT tenant_id,key_tuple,request_key,operation_index,lower(during),upper(during) FROM "+table(h.owner.schema, "calendar")+" ORDER BY request_key,operation_index")
	if e != nil {
		return state, nil, e
	}
	for rows.Next() {
		var tenant, key string
		var tuple []byte
		var ordinal int
		var start, end time.Time
		if e = rows.Scan(&tenant, &tuple, &key, &ordinal, &start, &end); e != nil {
			_ = rows.Close()
			return state, nil, e
		}
		parts, err := independentTuple(tuple)
		if err != nil {
			_ = rows.Close()
			return state, nil, err
		}
		state.Reservations = append(state.Reservations, oracle.Range{Key: oracle.Key{Resource: "calendar", Tenant: tenant, Parts: parts}, ID: fmt.Sprintf("%s/%d", key, ordinal), Start: start.UnixMicro(), End: end.UnixMicro()})
	}
	e = rows.Err()
	_ = rows.Close()
	if e != nil {
		return state, nil, e
	}
	if e = tx.Commit(); e != nil {
		return state, nil, e
	}
	return state, receipts, nil
}
func levels(t *testing.T) []int {
	t.Helper()
	raw := os.Getenv("ACTIONGUARD_CLIENT_LEVELS")
	if raw == "" {
		raw = "2,4,8"
	}
	out := []int{}
	for _, v := range strings.Split(raw, ",") {
		n, e := strconv.Atoi(v)
		if e != nil || n < 2 || n > 256 {
			t.Fatal("invalid client level")
		}
		out = append(out, n)
	}
	return out
}
func TestPhase2CCampaigns(t *testing.T) {
	seeds := []int64{20261209}
	if os.Getenv("ACTIONGUARD_PROFILE") == "extended" {
		seeds = []int64{20261209, 1, 417738}
	}
	for _, clients := range levels(t) {
		for _, seed := range seeds {
			for _, mode := range []string{"counter_hot", "ranges_overlap", "ranges_adjacent", "mixed", "repeated", "independent", "opposite", "stateful", "catalog_race"} {
				t.Run(fmt.Sprintf("clients_%d/seed_%d/%s", clients, seed, mode), func(t *testing.T) { runCampaign(t, clients, seed, mode) })
			}
		}
	}
}
func runCampaign(t *testing.T, clients int, seed int64, mode string) {
	h := newHarness(t, "16")
	rng := rand.New(rand.NewSource(seed))
	ops := []contract.Operation{add()}
	switch mode {
	case "ranges_overlap", "ranges_adjacent":
		ops = []contract.Operation{readReservations(), reserve()}
	case "mixed", "stateful", "catalog_race":
		ops = []contract.Operation{add(), reserve()}
	case "repeated":
		ops = []contract.Operation{add(), add()}
	case "opposite":
		second := add()
		name := "b"
		second.Keys = []expr.Source{{Op: "literal", Type: expr.ID, Value: &name}}
		ops = []contract.Operation{add(), second}
	}
	p := h.plan("campaign", ops...)
	var reverse *Plan
	if mode == "opposite" {
		rev := []contract.Operation{ops[1], ops[0]}
		reverse = h.plan("reverse", rev...)
	}
	accounts := []string{"a"}
	if mode == "stateful" {
		accounts = []string{"a", "b", "c", "d"}
	}
	if mode == "independent" {
		accounts = []string{}
		for i := 0; i < clients; i++ {
			accounts = append(accounts, fmt.Sprintf("a_%d", i))
		}
	}
	if mode == "opposite" {
		accounts = append(accounts, "b")
	}
	initial := oracle.State{Bounds: map[string]int64{"credits": 16}, Counters: map[string]int64{}, Reservations: []oracle.Range{}}
	for _, a := range accounts {
		h.seed(a, 8)
		initial.Counters[(oracle.Key{Resource: "credits", Tenant: "tenant", Parts: []string{a}}).String()] = 8
	}
	c := campaign{CatalogBefore: 1, CatalogAfter: 1, Version: "actionguard.history/v1", Seed: seed, Clients: clients, PoolLimit: 16, Initial: initial, History: make([]oracle.Record, clients)}
	bounds := map[string]int64{"credits": 16}
	base := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	prepared := make([]*Bound, clients)
	for i := 0; i < clients; i++ {
		account := "a"
		if mode == "independent" {
			account = accounts[i]
		}
		if mode == "stateful" {
			account = accounts[rng.Intn(len(accounts))]
		}
		delta := int64(1)
		if rng.Intn(2) == 0 {
			delta = -1
		}
		start, end := base, base.Add(time.Hour)
		if mode == "ranges_adjacent" {
			start = base.Add(time.Duration(i) * time.Minute)
			end = start.Add(time.Minute)
		}
		if mode == "stateful" {
			delta = []int64{-1, 1, math.MinInt64, math.MaxInt64, 0}[rng.Intn(5)]
			start = base.Add(time.Duration(rng.Intn(4)) * time.Minute)
			end = start.Add(time.Duration(rng.Intn(3)) * time.Minute)
		}
		key := fmt.Sprintf("intent_%d", i)
		plan := p
		if mode == "opposite" && i%2 == 1 {
			plan = reverse
		}
		raw := input(account, strconv.FormatInt(delta, 10), start.Format(time.RFC3339Nano), end.Format(time.RFC3339Nano), "unused")
		b, e := plan.Bind(raw, "tenant", key)
		if e != nil && (mode != "stateful" || end.After(start)) {
			t.Fatal(e)
		}
		prepared[i] = b
		action := oracle.Action{ID: key, Ops: []oracle.Op{}}
		requested := ops
		if mode == "opposite" && i%2 == 1 {
			requested = []contract.Operation{ops[1], ops[0]}
		}
		for _, op := range requested {
			k := oracle.Key{Resource: op.Resource, Tenant: "tenant", Parts: []string{account}}
			if mode == "opposite" && len(op.Keys) > 0 && op.Keys[0].Op == "literal" {
				k.Parts = []string{*op.Keys[0].Value}
			}
			action.Ops = append(action.Ops, oracle.Op{Kind: op.Kind, Key: k, Delta: delta, Start: start.UnixMicro(), End: end.UnixMicro()})
		}
		c.History[i] = oracle.Record{CallID: fmt.Sprintf("call_%d", i), Action: action, Input: raw, Fingerprint: b.Fingerprint()}
	}
	var clock atomic.Uint64
	var ready, done sync.WaitGroup
	startAll := make(chan struct{})
	ready.Add(clients)
	done.Add(clients)
	for i := 0; i < clients; i++ {
		go func(i int) {
			defer done.Done()
			ready.Done()
			<-startAll
			c.History[i].Invocation = clock.Add(1)
			r := Result{Status: Status("invalid"), Code: "invalid_range"}
			if prepared[i] != nil {
				r = h.runtime.ExecuteAdmissionV2(h.ctx, prepared[i], RetryPolicy{MaxAttempts: 20, Backoff: time.Millisecond})
			}
			c.History[i].Completion = clock.Add(1)
			c.History[i].SQLState = r.SQLState
			c.History[i].Constraint = r.Constraint
			c.History[i].Status = string(r.Status)
			c.History[i].Code = r.Code
			c.History[i].AdmissionAttempts = r.AdmissionAttempts
			c.History[i].BusinessAttempts = r.BusinessAttempts
		}(i)
	}
	ready.Wait()
	migration := make(chan error, 1)
	if mode == "catalog_race" {
		c.CatalogInvocation = clock.Add(1)
		go func() {
			next := h.def.Definition()
			next.Version = "2"
			d, e := catalog.New(next)
			if e != nil {
				migration <- e
				return
			}
			for n := 0; n < 20; n++ {
				e = h.owner.ChangeCatalog(h.ctx, 1, d)
				if e == nil || !errorResult(e, false).AutomaticRetryEligible {
					migration <- e
					return
				}
			}
			migration <- e
		}()
	}
	close(startAll)
	done.Wait()
	if mode == "catalog_race" {
		if e := <-migration; e != nil {
			t.Fatal(e)
		}
		c.CatalogCompletion = clock.Add(1)
		var epoch int64
		if e := h.owner.pool.QueryRowContext(h.ctx, "SELECT epoch FROM "+qualified(h.owner.schema, "head")).Scan(&epoch); e != nil || epoch != 2 {
			t.Fatal("catalog did not activate", epoch, e)
		}
		c.CatalogAfter = epoch
	}
	final, receipts, e := independentSnapshot(h, bounds)
	if e != nil {
		saveCampaign(t, c)
		t.Fatal(e)
	}
	c.Final = final
	for i := range c.History {
		c.History[i].Receipt = receipts[c.History[i].Action.ID]
		if c.History[i].Receipt == "" {
			c.History[i].Receipt = "missing"
		}
	}
	progress := false
	for _, r := range c.History {
		if r.Status == "infrastructure" || (r.Status == "stale" && mode != "catalog_race") || (r.Status == "invalid" && mode != "stateful") {
			saveCampaign(t, c)
			t.Fatalf("unexpected campaign outcome %+v", r)
		}
		if r.AdmissionAttempts > 20 || r.BusinessAttempts > 20 {
			t.Fatal("unbounded retries")
		}
		if receipts[r.Action.ID] == "committed" {
			progress = true
		}
	}
	if !progress && mode != "catalog_race" && mode != "stateful" {
		saveCampaign(t, c)
		t.Fatal("healthy campaign made no committed progress")
	}
	c.Checks = []oracle.Check{oracle.Invariants(final), oracle.Reconcile(initial, final, c.History), oracle.Search(initial, final, c.History, false, 1000000), oracle.Search(initial, final, c.History, true, 1000000)}
	saveCampaign(t, c)
	for i, check := range c.Checks {
		if check.Status == "FAIL" {
			t.Fatalf("oracle %s: %+v", check.Property, check)
		}
		if i < 2 && check.Status != "PASS" {
			t.Fatalf("required state check %+v", check)
		}
		if clients <= 8 && check.Status != "PASS" {
			t.Fatalf("small-history check %+v", check)
		}
	}
	h.oracle()
	assertHygiene(t, h)
}
func assertHygiene(t *testing.T, h *harness) {
	t.Helper()
	deadline, cancel := context.WithTimeout(h.ctx, 5*time.Second)
	defer cancel()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		stats := h.runtime.pool.Stats()
		var active int
		e := h.owner.pool.QueryRowContext(deadline, "SELECT count(*) FROM pg_stat_activity WHERE usename=$1 AND xact_start IS NOT NULL", h.role).Scan(&active)
		if e != nil {
			t.Fatal(e)
		}
		if active == 0 && stats.InUse == 0 {
			t.Logf("hygiene connections_in_use=0 active_transactions=0 wait_count=%d", stats.WaitCount)
			return
		}
		select {
		case <-deadline.Done():
			t.Fatalf("leaked runtime resources: active=%d pool=%+v", active, stats)
		case <-ticker.C:
		}
	}
}
func TestPhase2CDuplicateReconciliation(t *testing.T) {
	h := newHarness(t, "16")
	p := h.plan("duplicate", add())
	h.seed("a", 8)
	b := h.bound(p, "duplicate", "a", "-1", "", "")
	initial, _, err := independentSnapshot(h, map[string]int64{"credits": 16})
	if err != nil {
		t.Fatal(err)
	}
	c := campaign{Version: "actionguard.history/v1", Clients: 16, PoolLimit: 16, Initial: initial, History: make([]oracle.Record, 16)}
	var clock atomic.Uint64
	var ready, done sync.WaitGroup
	gate := make(chan struct{})
	ready.Add(16)
	done.Add(16)
	for i := 0; i < 16; i++ {
		go func(i int) {
			defer done.Done()
			ready.Done()
			<-gate
			r := &c.History[i]
			r.CallID = fmt.Sprintf("duplicate_%d", i)
			r.Action = oracle.Action{ID: "duplicate", Ops: []oracle.Op{{Kind: "add_counter", Key: oracle.Key{Resource: "credits", Tenant: "tenant", Parts: []string{"a"}}, Delta: -1}}}
			r.Input = input("a", "-1", "", "", "unused")
			r.Fingerprint = b.Fingerprint()
			r.Invocation = clock.Add(1)
			result := h.runtime.ExecuteAdmissionV2(h.ctx, b, RetryPolicy{MaxAttempts: 20, Backoff: time.Millisecond})
			r.Completion = clock.Add(1)
			r.Status, r.Code = string(result.Status), result.Code
			r.SQLState, r.Constraint = result.SQLState, result.Constraint
			r.AdmissionAttempts, r.BusinessAttempts = result.AdmissionAttempts, result.BusinessAttempts
		}(i)
	}
	ready.Wait()
	close(gate)
	done.Wait()
	committed := 0
	for _, r := range c.History {
		if r.Status == string(Committed) {
			committed++
		} else if r.Status != string(Replayed) {
			saveCampaign(t, c)
			t.Fatal(r)
		}
	}
	if committed != 1 || h.value("a") != 7 {
		t.Fatal("duplicate effects")
	}
	final, receipts, err := independentSnapshot(h, initial.Bounds)
	if err != nil {
		t.Fatal(err)
	}
	c.Final = final
	for i := range c.History {
		c.History[i].Receipt = receipts["duplicate"]
	}
	c.Checks = []oracle.Check{oracle.Invariants(final), oracle.Reconcile(initial, final, c.History)}
	saveCampaign(t, c)
	for _, check := range c.Checks {
		if check.Status != "PASS" {
			t.Fatalf("duplicate oracle: %+v", check)
		}
	}
	requireStatus(t, h.runtime.Reconcile(h.ctx, "tenant", "duplicate", b.Fingerprint()), Replayed)
	assertHygiene(t, h)
}
