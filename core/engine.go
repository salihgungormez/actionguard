// Package core is an isolated experimental composition, not an accepted service.
package core

import (
	a "actionguard.dev/actionguard/adaptive"
	"actionguard.dev/actionguard/compiler"
	"actionguard.dev/actionguard/postgres"
	"actionguard.dev/experimental-core/intent"
	"actionguard.dev/recovery/recovery"
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"
)

const Version = "actionguard.experimental-core/v1.2-network-bounds"

type Policy string

const (
	Direct   Policy = "direct"
	Pairwise Policy = "pairwise"
	Indexed  Policy = "indexed"
	Adaptive Policy = "adaptive"
)

var (
	ErrInvalid = errors.New("invalid core request")
	ErrClosed  = errors.New("core closed")
	ErrPlan    = errors.New("unknown or stale intention plan")
)

type Config struct {
	DSN, Schema       string
	Admission         postgres.AdmissionProtocol
	Policy            Policy
	Initial           a.Policy
	Workers, Capacity int
	Retry             postgres.RetryPolicy
	Store             *intent.Store
}

func Validate(c Config) error {
	if c.Policy != Adaptive && c.Initial != "" {
		return ErrInvalid
	}
	if c.DSN == "" || c.Schema == "" || (c.Admission != postgres.AdmissionV1 && c.Admission != postgres.AdmissionV2) || (c.Policy != Direct && c.Policy != Pairwise && c.Policy != Indexed && c.Policy != Adaptive) || c.Workers < 1 || c.Workers > 32 || c.Capacity < 8 || c.Capacity > 128 || c.Retry.MaxAttempts < 1 || c.Retry.MaxAttempts > 20 || c.Retry.Backoff < 0 || c.Retry.Backoff > time.Second {
		return ErrInvalid
	}
	if c.Policy == Adaptive && (c.Initial != a.SerialDirect && c.Initial != a.Pairwise && c.Initial != a.Indexed) {
		return ErrInvalid
	}
	return nil
}

type entry struct {
	program *compiler.Program
	plan    *postgres.Plan
}
type Request struct {
	host        *Engine
	e           *entry
	bound       *postgres.Bound
	input       []byte
	tenant, key string
	ap          *a.Prepared
}

func (r *Request) Fingerprint() string {
	if r == nil || r.bound == nil {
		return ""
	}
	return r.bound.Fingerprint()
}
func (r *Request) PlanDigest() string {
	if r == nil || r.e == nil {
		return ""
	}
	return r.e.plan.Hash()
}
func (r *Request) Intention() intent.Record {
	if r == nil || r.e == nil {
		return intent.Record{}
	}
	return intent.Record{Version: intent.Version, Tenant: r.tenant, Key: r.key, Contract: r.e.program.Hash(), Plan: r.PlanDigest(), Fingerprint: r.Fingerprint(), Inputs: append(json.RawMessage{}, r.input...)}
}

type Engine struct {
	metricsSaturated bool
	mu               sync.RWMutex
	cfg              Config
	db               *postgres.DB
	plans            map[string]*entry
	active           chan struct{}
	root             context.Context
	cancel           context.CancelFunc
	wg               sync.WaitGroup
	closed           bool
	once             sync.Once
	done             chan struct{}
	shutdownErr      error
	as               *a.Engine
	observer         *recovery.Worker
	metrics          [9]uint64
}

func Open(ctx context.Context, c Config) (*Engine, error) {
	if ctx == nil || Validate(c) != nil {
		return nil, ErrInvalid
	}
	db, err := postgres.Open(ctx, c.DSN, c.Schema)
	if err != nil {
		return nil, err
	}
	root, cancel := context.WithCancel(context.Background())
	h := &Engine{cfg: c, db: db, plans: map[string]*entry{}, active: make(chan struct{}, c.Capacity), root: root, cancel: cancel, done: make(chan struct{})}
	if c.Policy != Direct {
		sc, ce := schedulingConfig(c)
		if ce != nil {
			cancel()
			db.Close()
			return nil, ce
		}
		h.as, err = a.New(db, sc)
	}

	if err != nil {
		cancel()
		db.Close()
		return nil, err
	}
	h.observer, err = recovery.New(db, recovery.Config{Workers: 4, MaxQueued: c.Capacity, ObservationTimeout: 30 * time.Second})
	if err != nil {
		h.Shutdown(context.Background())
		return nil, err
	}
	return h, nil
}
func (h *Engine) begin(ctx context.Context) (context.Context, func(), error) {
	if h == nil || ctx == nil || h.cancel == nil {
		return nil, nil, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, nil, ErrClosed
	}
	h.wg.Add(1)
	child, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(h.root, cancel)
	return child, func() { stop(); cancel(); h.wg.Done() }, nil
}
func (h *Engine) Compile(ctx context.Context, source []byte) (string, error) {
	if len(source) > 256*1024 {
		return "", ErrInvalid
	}
	ctx, done, err := h.begin(ctx)
	if err != nil {
		return "", err
	}
	defer done()
	p, di := compiler.Compile(source)
	if len(di) > 0 {
		return "", ErrInvalid
	}
	plan, err := h.db.Compile(ctx, p)
	if err != nil {
		return "", err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return "", ErrClosed
	}
	if _, ok := h.plans[plan.Hash()]; !ok && len(h.plans) >= 16 {
		return "", ErrInvalid
	}
	h.plans[plan.Hash()] = &entry{p, plan}
	return plan.Hash(), nil
}
func (h *Engine) Explain(digest string) []byte {
	if h == nil {
		return nil
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	if e := h.plans[digest]; e != nil {
		return e.plan.Explain()
	}
	return nil
}
func (h *Engine) Bind(ctx context.Context, digest string, input []byte, tenant, key string) (*Request, error) {
	return h.bind(ctx, digest, input, tenant, key, true)
}
func (h *Engine) bind(ctx context.Context, digest string, input []byte, tenant, key string, persist bool) (*Request, error) {
	if len(input) > 256*1024 {
		return nil, ErrInvalid
	}
	ctx, done, err := h.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	select {
	case h.active <- struct{}{}:
		defer func() { <-h.active }()
	default:
		return nil, intent.ErrBusy
	}
	h.mu.RLock()
	e := h.plans[digest]
	closed := h.closed
	h.mu.RUnlock()
	if closed {
		return nil, ErrClosed
	}
	if e == nil {
		return nil, ErrPlan
	}
	b, err := e.plan.Bind(input, tenant, key)
	if err != nil {
		return nil, ErrInvalid
	}
	normalized, err := normalizedInputs(e.program, input)
	if err != nil {
		return nil, err
	}
	nb, err := e.plan.Bind(normalized, tenant, key)
	if err != nil || nb.Fingerprint() != b.Fingerprint() {
		return nil, ErrInvalid
	}
	b = nb
	input = normalized
	r := &Request{host: h, e: e, bound: b, input: append([]byte{}, input...), tenant: tenant, key: key}
	if h.cfg.Policy != Direct {
		r.ap, err = a.Prepare(e.plan, e.program, input, tenant, key)
	}

	if err != nil {
		return nil, err
	}
	if persist && h.cfg.Store != nil {
		if err = h.cfg.Store.Save(r.Intention()); err != nil {
			return nil, err
		}
	}
	return r, nil
}
func (h *Engine) BindIntention(ctx context.Context, r intent.Record) (*Request, error) {
	ctx, done, err := h.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	if r.Version != intent.Version {
		return nil, ErrInvalid
	}
	v, err := h.bind(ctx, r.Plan, r.Inputs, r.Tenant, r.Key, false)
	if err != nil {
		return nil, err
	}
	if v.Fingerprint() != r.Fingerprint || v.e.program.Hash() != r.Contract {
		return nil, ErrPlan
	}
	if h.cfg.Store != nil {
		if err := h.cfg.Store.Save(v.Intention()); err != nil {
			return nil, err
		}
	}
	return v, nil
}
func local(r *Request, status postgres.Status, code string) postgres.Result {
	return postgres.Result{Status: status, Code: code, PlanDigest: r.PlanDigest(), Fingerprint: r.Fingerprint()}
}
func (h *Engine) Execute(ctx context.Context, r *Request) (postgres.Result, error) {
	if r == nil || r.host != h || r.bound == nil {
		return postgres.Result{}, ErrInvalid
	}
	ctx, done, err := h.begin(ctx)
	if err != nil {
		return postgres.Result{}, err
	}
	defer done()
	select {
	case h.active <- struct{}{}:
		defer func() { <-h.active }()
	default:
		h.recordStatus(postgres.Rejected)
		return local(r, postgres.Rejected, "host_backpressure"), nil
	}
	var result postgres.Result
	switch h.cfg.Policy {
	case Direct:
		result = h.db.ExecuteProtocols(ctx, r.bound, h.cfg.Admission, postgres.PrelockV1Locking, h.cfg.Retry)
	case Pairwise, Indexed, Adaptive:
		handle, e := h.as.Submit(ctx, r.ap)
		if e != nil {
			result = local(r, postgres.Rejected, "scheduler_admission_rejected")
		} else {
			o, e := handle.Wait(context.Background())
			if e != nil || o.Result == nil {
				result = local(r, postgres.Unknown, "execution_outcome_unavailable")
				if e == nil && (o.Local == "canceled_before_start" || o.Local == "closed_before_start" || o.Local == "backend_admission_rejected") {
					result = local(r, postgres.Canceled, o.Local)
				}
			} else {
				result = *o.Result
			}
		}
	default:
		return postgres.Result{}, ErrInvalid
	}
	h.recordStatus(result.Status)
	return result, nil
}
func (h *Engine) Observe(ctx context.Context, tenant, key, fp string) (postgres.Result, error) {
	ctx, done, err := h.begin(ctx)
	if err != nil {
		return postgres.Result{}, err
	}
	defer done()
	handle, err := h.observer.Submit(ctx, recovery.Identity{Tenant: tenant, Key: key, Fingerprint: fp})
	if err != nil {
		return postgres.Result{Status: postgres.Unknown, Code: "observation_unavailable", Fingerprint: fp}, nil
	}
	o, err := handle.Wait(context.Background())
	if err != nil {
		return postgres.Result{Status: postgres.Unknown, Code: "observation_unavailable", Fingerprint: fp}, nil
	}
	if o.State == recovery.ConfirmedCommitted {
		return o.Native, nil
	}
	if o.State == recovery.IdentityMismatch {
		return postgres.Result{Status: postgres.Rejected, Code: "request_identity_mismatch", Fingerprint: fp}, nil
	}
	return postgres.Result{Status: postgres.Unknown, Code: "reconciliation_unresolved", Fingerprint: fp}, nil
}
func (h *Engine) Metrics() [9]uint64 { h.mu.RLock(); defer h.mu.RUnlock(); return h.metrics }
func (h *Engine) Shutdown(ctx context.Context) error {
	if h == nil || ctx == nil || h.cancel == nil {
		return ErrInvalid
	}
	h.once.Do(func() {
		h.mu.Lock()
		h.closed = true
		h.cancel()
		h.mu.Unlock()
		if h.as != nil {
			h.as.Close()
		}
		if h.observer != nil {
			h.observer.Close()
		}
		go func() {
			h.wg.Wait()
			var e error
			if h.as != nil {
				e = errors.Join(e, h.as.Shutdown(context.Background()))
			}
			if h.observer != nil {
				e = errors.Join(e, h.observer.Shutdown(context.Background()))
			}
			h.shutdownErr = errors.Join(e, h.db.Close())
			close(h.done)
		}()
	})
	select {
	case <-h.done:
		return h.shutdownErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (h *Engine) recordStatus(status postgres.Status) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for i, s := range []postgres.Status{postgres.Committed, postgres.Replayed, postgres.Rejected, postgres.Stale, postgres.Aborted, postgres.Exhausted, postgres.Infrastructure, postgres.Unknown, postgres.Canceled} {
		if s == status {
			if h.metrics[i] == ^uint64(0) {
				h.metricsSaturated = true
			} else {
				h.metrics[i]++
			}
			return
		}
	}
}
func (h *Engine) MetricsSaturated() bool {
	if h == nil {
		return false
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.metricsSaturated
}

// All scheduled Core policies use the accepted uncertainty-owning controller.
// Fixed policies retain their selected backend but do not switch strategies.
func schedulingConfig(c Config) (a.Config, error) {
	if Validate(c) != nil || c.Policy == Direct {
		return a.Config{}, ErrInvalid
	}
	mode, policy := a.Fixed, a.Pairwise
	switch c.Policy {
	case Pairwise:
		policy = a.Pairwise
	case Indexed:
		policy = a.Indexed
	case Adaptive:
		mode, policy = a.Adaptive, c.Initial
	default:
		return a.Config{}, ErrInvalid
	}
	return a.Config{Mode: mode, Policy: policy, Workers: c.Workers, BatchSize: 8, MaxOutstanding: c.Capacity, MaxChargedBytes: 128 * 1024 * 1024, MaxFootprints: 65536, Admission: c.Admission, Locking: postgres.PrelockV1Locking, Retry: c.Retry}, nil
}

// SchedulingSnapshot returns defensive controller diagnostics. Direct execution
// has no scheduler ownership and returns false; Unknown still stays Unknown.
func (h *Engine) SchedulingSnapshot() (a.Snapshot, bool) {
	if h == nil || h.as == nil {
		return a.Snapshot{}, false
	}
	return h.as.Snapshot(), true
}
