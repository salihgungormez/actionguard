package postgres

import (
	"context"
	"time"
)

// ExecuteAdmissionV2Prelocked explicitly selects the isolated Resource Prelock V1
// business protocol. Admission, identity, deadlines and retries remain V2.
func (d *DB) ExecuteAdmissionV2Prelocked(ctx context.Context, b *Bound, p RetryPolicy) Result {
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
			if domain {
				r = d.attemptBusinessPrelockV1(ctx, b)
			} else {
				r = d.attemptAdmissionV2(ctx, b, false)
			}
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
