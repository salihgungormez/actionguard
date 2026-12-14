package postgres

import (
	"actionguard.dev/actionguard/catalog"
	"bytes"
	"context"
	"database/sql"
	"errors"
	"github.com/lib/pq"
	"sort"
	"strconv"
)

// attemptBusinessPrelockV1 adds transaction-scoped reservation gates to the
// otherwise unchanged Admission V2 business algorithm. Exact parity is checked.
func (d *DB) attemptBusinessPrelockV1(ctx context.Context, b *Bound) Result {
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
		return validationResultV2(e, "schema_or_authority_mismatch")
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
	// PRELOCK V1 BEGIN: all native gates precede every counter row/domain SQL.
	gates, ge := reservationGates(h.token, h.descriptor.Definition(), binding, b.tenant)
	if ge != nil {
		return Result{Status: Infrastructure, Code: "prelock_projection_invalid"}
	}
	for _, gate := range gates {
		if _, e = tx.ExecContext(ctx, reservationGateSQL, gate); e != nil {
			return errorResult(e, false)
		}
	}
	// PRELOCK V1 END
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
