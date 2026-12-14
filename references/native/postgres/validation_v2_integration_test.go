//go:build postgres

package postgres

import (
	"strings"
	"testing"
)

func TestAdmissionV2InvalidAuthorityNoDML(t *testing.T) {
	h := newHarness(t, "100")
	p := h.plan("invalid_authority", add())
	h.seed("a", 50)
	trace := phase4Instrument(t, h, 1)
	trace.captureQueries = true
	if _, e := h.owner.pool.ExecContext(h.ctx, "ALTER TABLE "+qualified(h.owner.schema, "requests")+" ADD COLUMN unsupported_marker boolean"); e != nil {
		t.Fatal(e)
	}
	b := h.bound(p, "invalid_authority", "a", "-1", "", "")
	r := h.runtime.ExecuteAdmissionV2(h.ctx, b, RetryPolicy{MaxAttempts: 1})
	requireStatus(t, r, Infrastructure)
	if r.Code != "schema_or_authority_mismatch" {
		t.Fatal(r)
	}
	for _, q := range trace.queries {
		if q["stage"] == "admission_insert" {
			t.Fatal("request DML preceded attestation", q)
		}
	}
	var count int
	if e := h.owner.pool.QueryRowContext(h.ctx, "SELECT count(*) FROM "+qualified(h.owner.schema, "requests")).Scan(&count); e != nil || count != 0 || h.value("a") != 50 {
		t.Fatal("invalid authority committed work", count, e)
	}
	admissionEvidence(t, map[string]any{"scenario": "invalid_authority_before_dml", "result": r, "queries": trace.queries, "requests": count, "counter": h.value("a"), "oracle": "PASS"})
}
func TestAdmissionV2InvalidRegistrationRollsBackInsert(t *testing.T) {
	h := newHarness(t, "100")
	p := h.plan("invalid_registration", add())
	h.seed("a", 50)
	trace := phase4Instrument(t, h, 1)
	trace.captureQueries = true
	if _, e := h.owner.pool.ExecContext(h.ctx, "UPDATE "+qualified(h.owner.schema, "contracts")+" SET digest=$1 WHERE digest=$2", "sha256:"+strings.Repeat("0", 64), p.program.Hash()); e != nil {
		t.Fatal(e)
	}
	b := h.bound(p, "invalid_registration", "a", "-1", "", "")
	r := h.runtime.ExecuteAdmissionV2(h.ctx, b, RetryPolicy{MaxAttempts: 20})
	requireStatus(t, r, Infrastructure)
	if r.Code != "contract_registration_mismatch" || r.AdmissionAttempts != 1 || r.BusinessAttempts != 0 {
		t.Fatal("semantic invalidity retried", r)
	}
	inserts := 0
	registrations := 0
	for _, q := range trace.queries {
		if q["stage"] == "admission_insert" {
			inserts++
		}
		if q["stage"] == "contract_registration" {
			registrations++
		}
	}
	if inserts != 1 || registrations != 1 {
		t.Fatal("intended after-insert path not exercised", inserts, registrations)
	}
	var count int
	if e := h.owner.pool.QueryRowContext(h.ctx, "SELECT count(*) FROM "+qualified(h.owner.schema, "requests")).Scan(&count); e != nil || count != 0 || h.value("a") != 50 {
		t.Fatal("invalid registration escaped rollback", count, e)
	}
	admissionEvidence(t, map[string]any{"scenario": "invalid_registration_tentative_rollback", "result": r, "queries": trace.queries, "requests": count, "counter": h.value("a"), "oracle": "PASS"})
}
