package postgres

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"sort"
	"strconv"
	"time"

	"actionguard.dev/actionguard/catalog"
	"actionguard.dev/actionguard/expr"
	"github.com/lib/pq"
)

type Status string

const (
	Committed      Status = "committed"
	Replayed       Status = "replayed"
	Rejected       Status = "rejected"
	Stale          Status = "stale"
	Aborted        Status = "aborted"
	Exhausted      Status = "exhausted"
	Infrastructure Status = "infrastructure"
	Unknown        Status = "unknown"
	Canceled       Status = "canceled"
)

type Result struct {
	Status                 Status `json:"status"`
	AutomaticRetryEligible bool   `json:"automatic_retry_eligible"`
	Code                   string `json:"code"`
	SQLState               string `json:"sqlstate,omitempty"`
	Constraint             string `json:"constraint,omitempty"`
	AdmissionAttempts      int    `json:"admission_attempts"`
	BusinessAttempts       int    `json:"business_attempts"`
	PlanDigest             string `json:"plan_digest,omitempty"`
	Fingerprint            string `json:"fingerprint,omitempty"`
}
type RetryPolicy struct {
	MaxAttempts int
	Backoff     time.Duration
}

func policy(p RetryPolicy) (RetryPolicy, bool) {
	if p.MaxAttempts == 0 {
		p.MaxAttempts = 4
	}
	return p, p.MaxAttempts >= 1 && p.MaxAttempts <= 20 && p.Backoff >= 0 && p.Backoff <= time.Second
}
func errorResult(e error, commit bool) Result {
	r := Result{Status: Infrastructure, Code: "database_error"}
	var pe *pq.Error
	if errors.As(e, &pe) {
		r.SQLState = string(pe.Code)
		r.Constraint = pe.Constraint
	}
	if r.SQLState == "40001" || r.SQLState == "40P01" {
		r.Status = Aborted
		r.AutomaticRetryEligible = true
		r.Code = "retryable_abort"
		return r
	}
	if r.SQLState == "25P02" || (!commit && (r.SQLState == "55P03" || r.SQLState == "57014")) {
		r.Status = Aborted
		r.Code = "known_abort"
		return r
	}
	if commit {
		// Only an explicit non-commit error is definitive. Shutdown, EOF, timeout,
		// cancellation, ErrBadConn and ErrTxDone after entering Commit stay unknown.
		if len(r.SQLState) == 5 && (r.SQLState[:2] == "23" || r.SQLState[:2] == "22" || r.SQLState[:2] == "25" || r.SQLState[:2] == "42") {
			r.Code = "commit_rejected"
			return r
		}
		r.Status = Unknown
		r.Code = "commit_outcome_unknown"
		return r
	}
	if errors.Is(e, context.Canceled) || errors.Is(e, context.DeadlineExceeded) {
		r.Status = Canceled
		r.Code = "context_canceled"
	}
	return r
}
func finish(ctx context.Context, tx *sql.Tx, status Status) Result {
	if e := ctx.Err(); e != nil {
		return errorResult(e, false)
	}
	if e := tx.Commit(); e != nil {
		return errorResult(e, true)
	}
	return Result{Status: status, Code: "acknowledged"}
}
func rejected(code string) Result { return Result{Status: Rejected, Code: code} }
func stale() Result               { return Result{Status: Stale, Code: "catalog_token_mismatch"} }

// Execute owns admission and business transactions. Unknown is never retried
// automatically. Resubmit the identical Bound or use Reconcile after uncertainty.
func (d *DB) Execute(ctx context.Context, b *Bound, p RetryPolicy) Result {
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
			r = d.attempt(ctx, b, domain)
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
func (d *DB) attempt(ctx context.Context, b *Bound, business bool) Result {
	tx, e := d.begin(ctx)
	if e != nil {
		return errorResult(e, false)
	}
	defer rollback(tx)
	h, e := d.fence(ctx, tx, false)
	if e != nil {
		return errorResult(e, false)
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
	if exists && (catalog.Digest("actionguard.request/v1", storedIdentity) != fingerprint || catalog.Digest(Protocol, storedPlan) != storedPlanDigest) {
		return Result{Status: Infrastructure, Code: "request_record_corrupt"}
	}
	if exists && fingerprint != b.fingerprint {
		return rejected("request_identity_mismatch")
	}
	if exists && (!bytes.Equal(storedIdentity, b.identity) || !bytes.Equal(storedPlan, b.plan.explanation) || storedPlanDigest != b.plan.Hash() || storedContract != b.plan.program.Hash() || storedEpoch != b.plan.token.Epoch) {
		return Result{Status: Infrastructure, Code: "request_record_mismatch"}
	}
	if e = d.attest(ctx, tx, h, false); e != nil {
		return Result{Status: Infrastructure, Code: "schema_or_authority_mismatch"}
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
		return Result{Status: Infrastructure, Code: "contract_registration_mismatch"}
	}
	if e = h.descriptor.Match(b.plan.program); e != nil {
		return stale()
	}
	if !business {
		if !exists {
			_, e = tx.ExecContext(ctx, "INSERT INTO "+qualified(d.schema, "requests")+"(tenant_id,request_key,fingerprint,plan_digest,request_identity,plan,contract_digest,catalog_epoch,status) VALUES($1,$2,$3,$4,$5,$6,$7,$8,'accepted')", b.tenant, b.key, b.fingerprint, b.plan.Hash(), b.identity, b.plan.explanation, b.plan.program.Hash(), b.plan.token.Epoch)
			if e != nil {
				r := errorResult(e, false)
				var pe *pq.Error
				if errors.As(e, &pe) && r.SQLState == "23505" && pe.Schema == d.schema && pe.Table == "requests" && pe.Constraint == "requests_pkey" {
					r.Status = Aborted
					r.AutomaticRetryEligible = true
					r.Code = "admission_identity_race"
				}
				return r
			}
		}
		return finish(ctx, tx, Committed)
	}
	if !exists {
		return Result{Status: Infrastructure, Code: "admission_missing"}
	}
	// Rebind the retained complete input at the transaction boundary. Public
	// compiler.Binding/IR values supplied by callers never reach this path.
	binding, di := b.plan.program.Bind(b.input, b.tenant)
	if len(di) > 0 {
		return rejected("runtime_input_invalid")
	}
	by := map[string]catalog.Resource{}
	for _, r := range h.descriptor.Definition().Resources {
		by[r.Name] = r
	}
	type row struct {
		id  string
		key []byte
	}
	var locks []row
	seen := map[string]bool{}
	for _, f := range binding.Footprints {
		r := by[f.Identity.Resource]
		key, e := catalog.Tuple(f.Identity.Keys, r.KeyArity)
		if e != nil {
			return rejected("runtime_identity_invalid")
		}
		if r.Kind == "counter" {
			dedup := r.ID + ":" + string(key)
			if !seen[dedup] {
				seen[dedup] = true
				locks = append(locks, row{r.ID, key})
			}
		}
	}
	sort.Slice(locks, func(i, j int) bool {
		if locks[i].id != locks[j].id {
			return locks[i].id < locks[j].id
		}
		return bytes.Compare(locks[i].key, locks[j].key) < 0
	})
	for _, r := range locks {
		var v int64
		e = tx.QueryRowContext(ctx, "SELECT value FROM "+table(d.schema, r.id)+" WHERE tenant_id=$1 AND key_tuple=$2 FOR UPDATE", b.tenant, r.key).Scan(&v)
		if errors.Is(e, sql.ErrNoRows) {
			return rejected("counter_missing")
		}
		if e != nil {
			return errorResult(e, false)
		}
	}
	for i, st := range b.plan.statements {
		f := binding.Footprints[i]
		r := by[f.Identity.Resource]
		key, e := catalog.Tuple(f.Identity.Keys, r.KeyArity)
		if e != nil {
			return rejected("runtime_identity_invalid")
		}
		args := []any{b.tenant, key}
		switch st.Kind {
		case "read_counter":
			var v int64
			e = tx.QueryRowContext(ctx, st.SQL, args...).Scan(&v)
			if errors.Is(e, sql.ErrNoRows) {
				return rejected("counter_missing")
			}
		case "add_counter":
			delta, e2 := strconv.ParseInt(*binding.Operations[i].Delta, 10, 64)
			if e2 != nil {
				return rejected("runtime_delta_invalid")
			}
			args = append(args, delta)
			var v int64
			e = tx.QueryRowContext(ctx, st.SQL, args...).Scan(&v)
			if errors.Is(e, sql.ErrNoRows) {
				return rejected("counter_bounds")
			}
		case "read_reservations":
			args = append(args, f.Interval.Start, f.Interval.End)
			var n int64
			e = tx.QueryRowContext(ctx, st.SQL, args...).Scan(&n)
		case "reserve_interval":
			args = append(args, f.Interval.Start, f.Interval.End, b.key, i)
			var out sql.Result
			out, e = tx.ExecContext(ctx, st.SQL, args...)
			if e == nil {
				var n int64
				n, e = out.RowsAffected()
				if e == nil && n != 1 {
					return Result{Status: Infrastructure, Code: "reservation_row_count"}
				}
			}
		}
		if e != nil {
			result := errorResult(e, false)
			var pe *pq.Error
			if errors.As(e, &pe) && result.SQLState == "23P01" && pe.Schema == d.schema && pe.Table == "r_"+st.StorageID && pe.Constraint == st.Constraint {
				result.Status = Rejected
				result.Code = "reservation_conflict"
			}
			return result
		}
	}
	out, e := tx.ExecContext(ctx, "UPDATE "+qualified(d.schema, "requests")+" SET status='committed' WHERE tenant_id=$1 AND request_key=$2 AND fingerprint=$3 AND status='accepted'", b.tenant, b.key, b.fingerprint)
	if e != nil {
		return errorResult(e, false)
	}
	n, e := out.RowsAffected()
	if e != nil {
		return errorResult(e, false)
	}
	if n != 1 {
		return Result{Status: Infrastructure, Code: "completion_row_count"}
	}
	return finish(ctx, tx, Committed)
}

// Reconcile waits on the original request row. An accepted row never becomes
// success. This read does not execute domain work, replace identity or heal plans.
// Keep the original fingerprint durably if reconciliation across restart matters.
func (d *DB) Reconcile(ctx context.Context, tenant, key, fingerprint string) Result {
	for _, s := range []string{tenant, key} {
		if _, e := expr.Scalar(expr.ID, s); e != nil {
			return rejected("invalid_request_identity")
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	tx, e := d.begin(ctx)
	if e != nil {
		return Result{Status: Unknown, Code: "reconciliation_unavailable"}
	}
	defer rollback(tx)
	h, e := d.fence(ctx, tx, false)
	if e != nil {
		return Result{Status: Unknown, Code: "reconciliation_unavailable"}
	}
	var fp, status, planDigest string
	var identity, planBytes []byte
	e = tx.QueryRowContext(ctx, "SELECT fingerprint,status,request_identity,plan,plan_digest FROM "+qualified(d.schema, "requests")+" WHERE tenant_id=$1 AND request_key=$2 FOR UPDATE", tenant, key).Scan(&fp, &status, &identity, &planBytes, &planDigest)
	if e != nil {
		return Result{Status: Unknown, Code: "reconciliation_unresolved"}
	}
	if catalog.Digest("actionguard.request/v1", identity) != fp || catalog.Digest(Protocol, planBytes) != planDigest {
		return Result{Status: Unknown, Code: "reconciliation_record_mismatch"}
	}
	if fp != fingerprint {
		return rejected("request_identity_mismatch")
	}
	if e = d.attest(ctx, tx, h, false); e != nil {
		return Result{Status: Unknown, Code: "reconciliation_authority_mismatch"}
	}
	if status == "committed" {
		r := finish(ctx, tx, Replayed)
		r.Fingerprint = fp
		return r
	}
	return Result{Status: Unknown, Code: "no_committed_receipt", Fingerprint: fp}
}
