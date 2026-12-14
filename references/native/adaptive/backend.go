package adaptive

import (
	"actionguard.dev/actionguard/indexed"
	"actionguard.dev/actionguard/postgres"
	ref "actionguard.dev/actionguard/scheduler"
	"context"
	"sync"
)

func nativeFactory(db *postgres.DB, c Config) factory {
	return func(p Policy) (backend, error) {
		if p == SerialDirect {
			return newSerial(db, c), nil
		}
		if p == Pairwise {
			s, e := ref.NewWithExecutor(db, ref.Config{Workers: c.Workers, MaxQueued: c.BatchSize, MaxChargedBytes: c.MaxChargedBytes, MaxFootprints: c.MaxFootprints, Protocol: ref.Protocol(c.Admission), Policy: c.Retry}, c.Locking)
			if e != nil {
				return nil, e
			}
			return &pairBackend{s}, nil
		}
		if p == Indexed {
			s, e := indexed.NewWithExecutor(db, indexed.Config{Strategy: indexed.Indexed, IndexBudget: indexed.IndexBudget{Records: 131072, KeyBytes: 32 * 1024 * 1024, ProbeWork: 10000000}, Workers: c.Workers, MaxQueued: c.BatchSize, MaxChargedBytes: c.MaxChargedBytes, MaxFootprints: c.MaxFootprints, Protocol: indexed.Protocol(c.Admission), Policy: c.Retry}, c.Locking)
			if e != nil {
				return nil, e
			}
			return &indexBackend{s}, nil
		}
		return nil, ErrInvalid
	}
}

type pairBackend struct{ s *ref.Scheduler }

func (b *pairBackend) submit(r *request) (<-chan Outcome, error) {
	h, e := b.s.Submit(r.ctx, r.p.rp)
	if e != nil {
		return nil, e
	}
	out := make(chan Outcome, 1)
	go func() {
		o, e := h.Wait(context.Background())
		if e != nil {
			out <- Outcome{Local: "execution_outcome_unavailable"}
		} else {
			out <- Outcome{Local: o.Local, Result: o.Result}
		}
		close(out)
	}()
	return out, nil
}
func (b *pairBackend) close()                             { b.s.Close() }
func (b *pairBackend) shutdown(ctx context.Context) error { return b.s.Shutdown(ctx) }

type indexBackend struct{ s *indexed.Scheduler }

func (b *indexBackend) submit(r *request) (<-chan Outcome, error) {
	h, e := b.s.Submit(r.ctx, r.p.ip)
	if e != nil {
		return nil, e
	}
	out := make(chan Outcome, 1)
	go func() {
		o, e := h.Wait(context.Background())
		if e != nil {
			out <- Outcome{Local: "execution_outcome_unavailable"}
		} else {
			out <- Outcome{Local: o.Local, Result: o.Result}
		}
		close(out)
	}()
	return out, nil
}
func (b *indexBackend) close()                             { b.s.Close() }
func (b *indexBackend) shutdown(ctx context.Context) error { return b.s.Shutdown(ctx) }

type serialJob struct {
	r   *request
	out chan Outcome
}
type serialBackend struct {
	mu                 sync.Mutex
	execute            func(context.Context, *postgres.Bound, postgres.RetryPolicy) postgres.Result
	cfg                Config
	queue              chan serialJob
	done               chan struct{}
	closed, unresolved bool
}

func newSerial(db *postgres.DB, c Config) *serialBackend {
	b := &serialBackend{execute: func(ctx context.Context, b *postgres.Bound, p postgres.RetryPolicy) postgres.Result {
		return db.ExecuteProtocols(ctx, b, c.Admission, c.Locking, p)
	}, cfg: c, queue: make(chan serialJob, c.BatchSize), done: make(chan struct{})}
	go b.run()
	return b
}
func (b *serialBackend) submit(r *request) (<-chan Outcome, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrClosed
	}
	out := make(chan Outcome, 1)
	select {
	case b.queue <- serialJob{r, out}:
		return out, nil
	default:
		return nil, ErrBackpressure
	}
}
func (b *serialBackend) close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.closed {
		b.closed = true
		close(b.queue)
	}
}
func (b *serialBackend) shutdown(ctx context.Context) error {
	b.close()
	select {
	case <-b.done:
		b.mu.Lock()
		defer b.mu.Unlock()
		if b.unresolved {
			return ErrUnresolved
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (b *serialBackend) invoke(j serialJob) {
	returned := false
	defer func() {
		if !returned {
			_ = recover()
			b.mu.Lock()
			b.unresolved = true
			b.mu.Unlock()
			b.close()
			j.out <- Outcome{Local: "execution_outcome_unavailable"}
			close(j.out)
		}
	}()
	if j.r.ctx.Err() != nil {
		j.out <- Outcome{Local: "canceled_before_start"}
		close(j.out)
		returned = true
		return
	}
	r := b.execute(j.r.ctx, j.r.p.bound, b.cfg.Retry)
	if r.Status == postgres.Unknown {
		b.mu.Lock()
		b.unresolved = true
		b.mu.Unlock()
		b.close()
	}
	j.out <- Outcome{Local: "returned", Result: &r}
	close(j.out)
	returned = true
}
func (b *serialBackend) run() {
	defer func() { // Goexit can stop the sole worker; finish all never-invoked jobs.
		for j := range b.queue {
			j.out <- Outcome{Local: "closed_before_start"}
			close(j.out)
		}
		close(b.done)
	}()
	for j := range b.queue {
		b.invoke(j)
		b.mu.Lock()
		bad := b.unresolved
		b.mu.Unlock()
		if bad {
			return
		}
	}
}
