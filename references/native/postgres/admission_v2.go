package postgres

import (
	"actionguard.dev/actionguard/catalog"
	"bytes"
	"context"
	"database/sql"
	"errors"
	"time"
)

// AdmissionV2Protocol identifies the opt-in experiment, not a new identity,
// catalog, storage or plan hash domain. Execute remains the original V1 API.
const AdmissionV2Protocol = "actionguard.admission/v2-insert-first-serializable"

func insertFirstQuery(schema string) string {
	return "INSERT INTO " + qualified(schema, "requests") + "(tenant_id,request_key,fingerprint,plan_digest,request_identity,plan,contract_digest,catalog_epoch,status) VALUES($1,$2,$3,$4,$5,$6,$7,$8,'accepted') ON CONFLICT ON CONSTRAINT requests_pkey DO NOTHING RETURNING 1"
}

// ExecuteAdmissionV2 is an experimental explicit opt-in. Retry/deadline policy and
// reconciliation stay unchanged. Validation SQL error propagation is repaired;
// the derived business algorithm is protected by exact AST parity tests.
func (d *DB) ExecuteAdmissionV2(ctx context.Context, b *Bound, p RetryPolicy) Result {
	p, ok := policy(p)
	if !ok || b == nil || b.plan == nil || b.plan.schema != d.schema {
		return rejected("invalid_execution_request")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var admission, business int
	run := func(domain bool) Result {
		var r Result
		for n := 1; n <= p.MaxAttempts; n++ {
			if domain {
				business = n
			} else {
				admission = n
			}
			r = d.attemptAdmissionV2(ctx, b, domain)
			if r.Status != Aborted || !r.AutomaticRetryEligible {
				return r
			}
			if n == p.MaxAttempts {
				r.Status = Exhausted
				r.AutomaticRetryEligible = false
				r.Code = "retry_budget_exhausted"
				return r
			}
			delay := time.Duration(n) * p.Backoff
			if delay > time.Second {
				delay = time.Second
			}
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return errorResult(ctx.Err(), false)
			case <-timer.C:
			}
		}
		return r
	}
	r := run(false)
	if r.Status == Committed {
		r = run(true)
	}
	if ctx.Err() != nil && (r.Status == Infrastructure || (r.Status == Aborted && !r.AutomaticRetryEligible)) {
		r.Status = Canceled
		r.Code = "context_canceled"
	}
	r.AdmissionAttempts = admission
	r.BusinessAttempts = business
	r.PlanDigest = b.plan.Hash()
	r.Fingerprint = b.fingerprint
	return r
}
func (d *DB) attemptAdmissionV2(ctx context.Context, b *Bound, business bool) Result {
	if business {
		return d.attemptBusinessV2(ctx, b)
	}
	tx, e := d.begin(ctx)
	if e != nil {
		return errorResult(e, false)
	}
	defer rollback(tx)
	h, e := d.fence(ctx, tx, false)
	if e != nil {
		return errorResult(e, false)
	}
	// Establish physical schema and authority before any tentative request DML.
	// Cooperative catalog/schema/role changes retain the exclusive fence.
	if e = d.attest(ctx, tx, h, false); e != nil {
		return validationResultV2(e, "schema_or_authority_mismatch")
	}
	// Tentative local insertion is not admission success. The same shared fence
	// remains held through all retained-record/plan checks and COMMIT.
	var inserted int
	e = tx.QueryRowContext(ctx, insertFirstQuery(d.schema), b.tenant, b.key,
		b.fingerprint, b.plan.Hash(), b.identity, b.plan.explanation,
		b.plan.program.Hash(), b.plan.token.Epoch).Scan(&inserted)
	if e != nil && !errors.Is(e, sql.ErrNoRows) {
		return errorResult(e, false)
	}
	if e == nil && inserted != 1 {
		return Result{Status: Infrastructure, Code: "admission_insert_row_count"}
	}
	var fingerprint, status string
	var storedIdentity, storedPlan []byte
	var storedPlanDigest, storedContract string
	var storedEpoch int64
	e = tx.QueryRowContext(ctx, "SELECT fingerprint,status,request_identity,plan,plan_digest,contract_digest,catalog_epoch FROM "+qualified(d.schema, "requests")+" WHERE tenant_id=$1 AND request_key=$2 FOR UPDATE", b.tenant, b.key).Scan(&fingerprint, &status, &storedIdentity, &storedPlan, &storedPlanDigest, &storedContract, &storedEpoch)
	exists := e == nil
	if e != nil && !errors.Is(e, sql.ErrNoRows) {
		return errorResult(e, false)
	}
	if !exists {
		// A zero RETURNING result is not proof of an observable duplicate.
		// No COMMIT was attempted; rollback before a bounded fresh snapshot.
		return Result{Status: Aborted, AutomaticRetryEligible: true,
			Code: "admission_visibility_retry"}
	}
	if exists && (catalog.Digest("actionguard.request/v1", storedIdentity) != fingerprint || catalog.Digest(Protocol, storedPlan) != storedPlanDigest) {
		return Result{Status: Infrastructure, Code: "request_record_corrupt"}
	}
	if exists && fingerprint != b.fingerprint {
		return rejected("request_identity_mismatch")
	}
	if exists && (!bytes.Equal(storedIdentity, b.identity) || !bytes.Equal(storedPlan, b.plan.explanation) || storedPlanDigest != b.plan.Hash() || storedContract != b.plan.program.Hash() || storedEpoch != b.plan.token.Epoch) {
		return Result{Status: Infrastructure, Code: "request_record_mismatch"}
	}
	if exists && status == "committed" {
		return finish(ctx, tx, Replayed)
	}
	if exists && status != "accepted" {
		return Result{Status: Infrastructure, Code: "invalid_request_state"}
	}
	if h.token != b.plan.token {
		return stale()
	}
	if e = d.registered(ctx, tx, b.plan.program); e != nil {
		return validationResultV2(e, "contract_registration_mismatch")
	}
	if e = h.descriptor.Match(b.plan.program); e != nil {
		return stale()
	}
	return finish(ctx, tx, Committed)
}
