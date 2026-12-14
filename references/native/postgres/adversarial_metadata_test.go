//go:build postgres

package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/lib/pq"
	"testing"
	"time"
)

// Original failed cases, unchanged client counts, seeds and source operations.
// The ordinary extended matrix retains all original 216 cases per toolchain.
func TestPhase2CAdversarialRegressionCases(t *testing.T) {
	cases := []struct {
		clients int
		seed    int64
		mode    string
	}{
		{4, 20261209, "catalog_race"}, {4, 1, "ranges_adjacent"},
		{16, 20261209, "opposite"}, {16, 20261209, "ranges_overlap"},
		{16, 1, "ranges_overlap"}, {16, 417738, "catalog_race"},
		{32, 20261209, "counter_hot"}, {64, 417738, "independent"},
		{128, 1, "repeated"}, {128, 417738, "repeated"},
	}
	for _, c := range cases {
		t.Run(fmt.Sprintf("clients_%d/seed_%d/%s", c.clients, c.seed, c.mode), func(t *testing.T) { runCampaign(t, c.clients, c.seed, c.mode) })
	}
}

// This intentionally unsafe control is isolated to a newly created test function,
// not the real pg_control_system ACL or any managed business table. The second
// GRANT waits on the first uncommitted catalog update; its release reproduces the
// exact XX000 catalog race using an observed lock graph, not sleep-based timing.
func TestPhase2CPrivilegeACLNegativeControl(t *testing.T) {
	h := newHarness(t, "16")
	name := qualified(h.owner.schema, "acl_probe")
	if _, err := h.owner.pool.ExecContext(h.ctx, "CREATE FUNCTION "+name+"() RETURNS integer LANGUAGE SQL AS 'SELECT 1'"); err != nil {
		t.Fatal(err)
	}
	if _, err := h.owner.pool.ExecContext(h.ctx, "REVOKE ALL ON FUNCTION "+name+"() FROM PUBLIC"); err != nil {
		t.Fatal(err)
	}
	secondRole := h.role + "_acl"
	if _, err := h.owner.pool.ExecContext(h.ctx, "CREATE ROLE "+quote(secondRole)+" NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := h.owner.pool.ExecContext(ctx, "DROP FUNCTION "+name+"()"); err != nil {
			t.Errorf("ACL control function cleanup: %v", err)
		}
		if _, err := h.owner.pool.ExecContext(ctx, "DROP ROLE "+quote(secondRole)); err != nil {
			t.Errorf("ACL control role cleanup: %v", err)
		}
	})
	first, err := h.owner.pool.BeginTx(h.ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(first)
	second, err := h.owner.pool.BeginTx(h.ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(second)
	firstPID := backend(t, h.ctx, first)
	secondPID := backend(t, h.ctx, second)
	if _, err = first.ExecContext(h.ctx, "GRANT EXECUTE ON FUNCTION "+name+"() TO "+quote(h.role)); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, e := second.ExecContext(h.ctx, "GRANT EXECUTE ON FUNCTION "+name+"() TO "+quote(secondRole))
		done <- e
	}()
	observed := blockedBy(t, h, firstPID)
	if observed != secondPID {
		t.Fatal("unexpected control waiter", observed, secondPID)
	}
	if err = first.Commit(); err != nil {
		t.Fatal(err)
	}
	select {
	case err = <-done:
	case <-h.ctx.Done():
		t.Fatal("ACL race did not complete", h.ctx.Err())
	}
	var pg *pq.Error
	if !errors.As(err, &pg) || string(pg.Code) != "XX000" || pg.Message != "tuple concurrently updated" {
		t.Fatalf("catalog control failed to reproduce expected error: %v", err)
	}
	classification := errorResult(err, false)
	if classification.AutomaticRetryEligible {
		t.Fatal("XX000 must not become a blanket automatic retry", classification)
	}
	rollback(second)
	var granted bool
	if e := h.owner.pool.QueryRowContext(h.ctx, "SELECT has_function_privilege($1,$2,'EXECUTE')", h.role, name+"()").Scan(&granted); e != nil || !granted {
		t.Fatal("first grant lost", granted, e)
	}
	faultEvidence(t, map[string]any{"mechanism": "two real overlapping GRANTs on an isolated test function", "sqlstate": string(pg.Code), "error": pg.Message, "first_backend": firstPID, "second_backend": secondPID, "first_grant_preserved": granted, "automatic_retry_eligible": classification.AutomaticRetryEligible})
}
