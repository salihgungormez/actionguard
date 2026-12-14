//go:build postgres

package phase4

import (
	"context"
	"database/sql"
	"encoding/json"
	"testing"
	"time"
)

func TestPhase4NativeReservationPrelock(t *testing.T) {
	h := newHarness(t, "1000000")
	tx, e := h.nativePool.BeginTx(h.ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if e != nil {
		t.Fatal(e)
	}
	defer tx.Rollback()
	identity, e := json.Marshal([]string{h.schema, "calendar", "tenant", "artist"})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = tx.ExecContext(h.ctx, "SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended($1,0))", string(identity)); e != nil {
		t.Fatal(e)
	}
	var owner int
	if e = tx.QueryRowContext(h.ctx, "SELECT pg_backend_pid()").Scan(&owner); e != nil {
		t.Fatal(e)
	}
	op := phase4Operation{Range: true, Keys: []string{"artist"}, Start: 1796817600000000, End: 1796817660000000}
	done := make(chan Result, 1)
	go func() { done <- phase4Native(h.ctx, h, "blocked", op, sql.LevelSerializable) }()
	deadline, stop := context.WithTimeout(h.ctx, 3*time.Second)
	defer stop()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		var blocked int
		e = h.admin.QueryRowContext(deadline, "SELECT count(*) FROM pg_stat_activity WHERE usename=$1 AND $2=ANY(pg_blocking_pids(pid)) AND wait_event='advisory'", h.role, owner).Scan(&blocked)
		if e != nil {
			t.Fatal(e)
		}
		if blocked > 0 {
			break
		}
		select {
		case <-deadline.Done():
			t.Fatal("native helper did not acquire the expected resource prelock")
		case <-ticker.C:
		}
	}
	other := op
	other.Keys = []string{"independent"}
	if result := phase4Native(deadline, h, "independent", other, sql.LevelSerializable); result.Status != Committed {
		t.Fatal("unrelated resource blocked", result)
	}
	if e = tx.Rollback(); e != nil {
		t.Fatal(e)
	}
	if result := <-done; result.Status != Committed {
		t.Fatal("blocked request did not complete", result)
	}
	if result := phase4Native(h.ctx, h, "overlap", op, sql.LevelSerializable); result.Status != Rejected || result.SQLState != "23P01" {
		t.Fatal("exclusion constraint weakened", result)
	}
	h.oracle()
	assertHygiene(t, h)
}
