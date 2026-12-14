package scheduler

import (
	"actionguard.dev/actionguard/postgres"
	"context"
)

// NewWithExecutor selects the native locking protocol independently of Protocol
// (admission) and the queue policy. Queue/lifecycle algorithms are unchanged.
func NewWithExecutor(db *postgres.DB, c Config, locking postgres.LockingProtocol) (*Scheduler, error) {
	if db == nil || (c.Protocol != V1 && c.Protocol != V2) || (locking != postgres.LegacyLocking && locking != postgres.PrelockV1Locking) {
		return nil, ErrInvalid
	}
	return newScheduler(c, func(ctx context.Context, b *postgres.Bound, p postgres.RetryPolicy) postgres.Result {
		return db.ExecuteProtocols(ctx, b, postgres.AdmissionProtocol(c.Protocol), locking, p)
	})
}
func DirectWithExecutor(ctx context.Context, db *postgres.DB, p *Prepared, a Protocol, l postgres.LockingProtocol, policy postgres.RetryPolicy) (postgres.Result, error) {
	if db == nil || p == nil || (a != V1 && a != V2) || (l != postgres.LegacyLocking && l != postgres.PrelockV1Locking) {
		return postgres.Result{}, ErrInvalid
	}
	return db.ExecuteProtocols(ctx, p.bound, postgres.AdmissionProtocol(a), l, policy), nil
}
