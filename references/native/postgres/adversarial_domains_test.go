//go:build postgres

package postgres

import (
	"database/sql"
	"testing"

	"actionguard.dev/actionguard/catalog"
	"actionguard.dev/actionguard/validation/oracle"
)

func TestPhase2CCatalogReservationDomain(t *testing.T) {
	h := newHarness(t, "16")
	old := h.plan("old_release", readReservations(), reserve())
	original := h.bound(old, "legacy", "artist", "0", "", "")
	requireStatus(t, h.run(original), Committed)
	next := h.def.Definition()
	next.Version = "2"
	def, e := catalog.New(next)
	if e != nil {
		t.Fatal(e)
	}
	if e = h.owner.ChangeCatalog(h.ctx, 1, def); e != nil {
		t.Fatal(e)
	}
	h.def = def
	requireStatus(t, h.run(h.bound(old, "stale_new", "artist", "0", "", "")), Stale)
	current := h.plan("new_release", readReservations(), reserve())
	rejected := h.run(h.bound(current, "overlap_new", "artist", "0", "", ""))
	requireStatus(t, rejected, Rejected)
	if rejected.Code != "reservation_conflict" {
		t.Fatal(rejected)
	}
	requireStatus(t, h.run(h.bound(current, "adjacent_new", "artist", "0", "2026-12-09T13:00:00Z", "2026-12-09T14:00:00Z")), Committed)
	state, _, e := independentSnapshot(h, map[string]int64{"credits": 16})
	if e != nil {
		t.Fatal(e)
	}
	check := oracle.Invariants(state)
	if check.Status != "PASS" || len(state.Reservations) != 2 {
		t.Fatal("catalog release split an invariant domain", check, state)
	}
	requireStatus(t, h.runtime.Reconcile(h.ctx, "tenant", "legacy", original.Fingerprint()), Replayed)
	assertHygiene(t, h)
	faultEvidence(t, map[string]any{"initial_epoch": 1, "final_epoch": 2, "old_storage": old.Snapshot().Resources, "new_storage": current.Snapshot().Resources, "final": state, "invariants": check})
}
func TestPhase2CExclusionDeadlock(t *testing.T) {
	h := newHarness(t, "16")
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
	if _, e = h.owner.fence(h.ctx, a, false); e != nil {
		t.Fatal(e)
	}
	if _, e = h.owner.fence(h.ctx, b, false); e != nil {
		t.Fatal(e)
	}
	insert := func(tx *sql.Tx, key, id string) error {
		_, e := tx.ExecContext(h.ctx, "INSERT INTO "+table(h.owner.schema, "calendar")+"(tenant_id,key_tuple,request_key,operation_index,during) VALUES('tenant',$1,$2,0,tstzrange('2026-12-09 12:00Z','2026-12-09 13:00Z','[)'))", oracleKey(key), id)
		return e
	}
	if e = insert(a, "a", "a_first"); e != nil {
		t.Fatal(e)
	}
	if e = insert(b, "b", "b_first"); e != nil {
		t.Fatal(e)
	}
	results := make(chan error, 2)
	go func() { e := insert(a, "b", "a_second"); rollback(a); results <- e }()
	go func() { e := insert(b, "a", "b_second"); rollback(b); results <- e }()
	victims := 0
	states := []string{}
	for i := 0; i < 2; i++ {
		e := <-results
		if e != nil {
			r := errorResult(e, false)
			states = append(states, r.SQLState)
			if r.SQLState != "40P01" || !r.AutomaticRetryEligible {
				t.Fatalf("unexpected exclusion deadlock result %v %+v", e, r)
			}
			victims++
		}
	}
	if victims != 1 {
		t.Fatal("expected one native exclusion deadlock victim", victims)
	}
	var count int
	if e = h.owner.pool.QueryRowContext(h.ctx, "SELECT count(*) FROM "+table(h.owner.schema, "calendar")).Scan(&count); e != nil || count != 0 {
		t.Fatal("native victim/survivor rollback leaked rows", count, e)
	}
	faultEvidence(t, map[string]any{"mechanism": "real native opposite-order GiST exclusion inserts; both controls rolled back", "victims": victims, "sqlstates": states, "rows": count})
}
