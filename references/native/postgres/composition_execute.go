package postgres

import (
	"context"
	"time"
)

type AdmissionProtocol string

const (
	AdmissionV1 AdmissionProtocol = "v1"
	AdmissionV2 AdmissionProtocol = "v2"
)

type LockingProtocol string

const (
	LegacyLocking    LockingProtocol = "legacy"
	PrelockV1Locking LockingProtocol = "resource-prelock-v1"
)

// ExecuteProtocols is a closed dispatcher. Unknown choices fail closed. No
// callbacks or caller-authored SQL are accepted. Existing APIs are unchanged.
func (d *DB) ExecuteProtocols(ctx context.Context, b *Bound, a AdmissionProtocol, l LockingProtocol, p RetryPolicy) Result {
	switch l {
	case LegacyLocking:
		switch a {
		case AdmissionV1:
			return d.Execute(ctx, b, p)
		case AdmissionV2:
			return d.ExecuteAdmissionV2(ctx, b, p)
		}
	case PrelockV1Locking:
		switch a {
		case AdmissionV1:
			return d.executeAdmissionV1Prelocked(ctx, b, p)
		case AdmissionV2:
			return d.ExecuteAdmissionV2Prelocked(ctx, b, p)
		}
	}
	return rejected("invalid_protocol_selection")
}

// The new V1-admission composition uses the frozen admission-only transaction
// and the sealed prelocked business transaction (including V2 error propagation).
func (d *DB) executeAdmissionV1Prelocked(ctx context.Context, b *Bound, p RetryPolicy) Result {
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
				r = d.attempt(ctx, b, false)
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
