package adaptive

import (
	"actionguard.dev/actionguard/compiler"
	"actionguard.dev/actionguard/conflict"
	"actionguard.dev/actionguard/indexed"
	"actionguard.dev/actionguard/postgres"
	ref "actionguard.dev/actionguard/scheduler"
	"context"
	"math"
	"sync"
	"time"
)

const Protocol = "actionguard.adaptive/v1-finite-cohort"

type Config struct {
	Mode                                              Mode
	Policy                                            Policy
	Workers, BatchSize, MaxOutstanding, MaxFootprints int
	MaxChargedBytes                                   int64
	Admission                                         postgres.AdmissionProtocol
	Locking                                           postgres.LockingProtocol
	Retry                                             postgres.RetryPolicy
}
type Prepared struct {
	bound      *postgres.Bound
	ip         *indexed.Prepared
	rp         *ref.Prepared
	action     *conflict.Action
	charge     int64
	footprints int
}

func Prepare(plan *postgres.Plan, program *compiler.Program, input []byte, tenant, key string) (*Prepared, error) {
	if plan == nil || program == nil || len(input) > 256*1024 {
		return nil, ErrInvalid
	}
	bound, e := plan.Bind(input, tenant, key)
	if e != nil {
		return nil, e
	}
	ip, e := indexed.Prepare(plan, program, input, tenant, key)
	if e != nil {
		return nil, e
	}
	rp, e := ref.Prepare(plan, program, input, tenant, key)
	if e != nil {
		return nil, e
	}
	tmpl, e := conflict.FromPlan(plan, program)
	if e != nil {
		return nil, e
	}
	a, e := tmpl.Bind(input, tenant, key)
	if e != nil {
		return nil, e
	}
	n := len(input) + len(plan.Explain()) + len(program.Canonical()) + len(a.Canonical())
	if n > 256*1024 {
		return nil, ErrInvalid
	}
	fp := len(a.Footprints())
	if fp < 1 || fp > 64 {
		return nil, ErrInvalid
	}
	return &Prepared{bound, ip, rp, a, 32768 + int64(n)*64 + int64(fp)*2048, fp}, nil
}

type Outcome struct {
	Local    string           `json:"local"`
	Result   *postgres.Result `json:"result,omitempty"`
	Policy   Policy           `json:"policy"`
	Epoch    uint64           `json:"epoch"`
	Sequence uint64           `json:"sequence"`
}
type Handle struct {
	e    *Engine
	r    *request
	done chan struct{}
	out  Outcome
}

func (h *Handle) Wait(ctx context.Context) (Outcome, error) {
	if h == nil || ctx == nil {
		return Outcome{}, ErrInvalid
	}
	select {
	case <-h.done:
		o := h.out
		if o.Result != nil {
			r := *o.Result
			o.Result = &r
		}
		return o, nil
	case <-ctx.Done():
		return Outcome{}, ctx.Err()
	}
}
func (h *Handle) Cancel()          { h.r.cancel(); h.e.signal() }
func (h *Handle) Sequence() uint64 { return h.r.seq }

type request struct {
	p      *Prepared
	ctx    context.Context
	cancel context.CancelFunc
	stop   func() bool
	h      *Handle
	seq    uint64
	epoch  uint64
	policy Policy
	state  string
}
type event struct {
	r *request
	o Outcome
}
type backend interface {
	submit(*request) (<-chan Outcome, error)
	close()
	shutdown(context.Context) error
}
type factory func(Policy) (backend, error)
type Snapshot struct {
	Queued, Outstanding, Footprints, Quarantined, EpochRemaining int
	ChargedBytes                                                 int64
	Epoch                                                        uint64
	Policy                                                       Policy
	Closed                                                       bool
	Decisions                                                    []Decision
	CompletedEpochs                                              uint64
	DecisionEvictions                                            uint64
}
type Engine struct {
	decisionEvictions       uint64
	mu                      sync.Mutex
	cfg                     Config
	pending                 []*request
	current                 []*request
	quarantine              []*request
	outstanding, footprints int
	bytes                   int64
	next, epoch             uint64
	closed, unresolved      bool
	fatal                   error
	remaining               int
	currentBackend          backend
	factory                 factory
	controller              controller
	lastCalls, lastExtra    int
	decisions               []Decision
	wake                    chan struct{}
	events                  chan event
	done                    chan struct{}
}

func New(db *postgres.DB, c Config) (*Engine, error) {
	if db == nil {
		return nil, ErrInvalid
	}
	return newEngine(c, nativeFactory(db, c))
}
func newEngine(c Config, f factory) (*Engine, error) {
	if (c.Mode != Fixed && c.Mode != Adaptive) || !validPolicy(c.Policy) || c.Workers < 1 || c.Workers > 32 || c.BatchSize < 1 || c.BatchSize > 64 || c.MaxOutstanding < c.BatchSize || c.MaxOutstanding > 1024 || c.MaxFootprints < 1 || c.MaxFootprints > 65536 || c.MaxChargedBytes < 32768 || c.MaxChargedBytes > 128*1024*1024 || f == nil || (c.Admission != postgres.AdmissionV1 && c.Admission != postgres.AdmissionV2) || (c.Locking != postgres.LegacyLocking && c.Locking != postgres.PrelockV1Locking) || c.Retry.MaxAttempts < 0 || c.Retry.MaxAttempts > 20 || c.Retry.Backoff < 0 || c.Retry.Backoff > time.Second {
		return nil, ErrInvalid
	}
	e := &Engine{cfg: c, factory: f, wake: make(chan struct{}, 1), events: make(chan event, c.BatchSize), done: make(chan struct{}), controller: controller{current: c.Policy}, decisions: make([]Decision, 0, 256)}
	go e.loop()
	return e, nil
}
func (e *Engine) Submit(ctx context.Context, p *Prepared) (*Handle, error) {
	if ctx == nil || p == nil || p.bound == nil || p.action == nil || p.charge <= 0 || p.footprints < 1 {
		return nil, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return nil, ErrClosed
	}
	if e.next == math.MaxUint64 || e.outstanding >= e.cfg.MaxOutstanding || p.charge > e.cfg.MaxChargedBytes-e.bytes || p.footprints > e.cfg.MaxFootprints-e.footprints {
		return nil, ErrBackpressure
	}
	child, cancel := context.WithCancel(ctx)
	e.next++
	r := &request{p: p, ctx: child, cancel: cancel, seq: e.next, state: "ingress"}
	h := &Handle{e: e, r: r, done: make(chan struct{})}
	r.h = h
	r.stop = context.AfterFunc(child, e.signal)
	e.pending = append(e.pending, r)
	e.outstanding++
	e.bytes += p.charge
	e.footprints += p.footprints
	e.signal()
	return h, nil
}
func (e *Engine) signal() {
	select {
	case e.wake <- struct{}{}:
	default:
	}
}
func (e *Engine) finishLocked(r *request, o Outcome, retain bool) {
	if r.state == "finished" || r.state == "quarantined" {
		return
	}
	r.stop()
	r.cancel()
	o.Policy = r.policy
	o.Epoch = r.epoch
	o.Sequence = r.seq
	if o.Result != nil {
		v := *o.Result
		o.Result = &v
	}
	r.h.out = o
	if retain {
		r.state = "quarantined"
		e.quarantine = append(e.quarantine, r)
	} else {
		r.state = "finished"
		e.outstanding--
		e.bytes -= r.p.charge
		e.footprints -= r.p.footprints
	}
	close(r.h.done)
}
func (e *Engine) cancelIngressLocked() {
	for i := 0; i < len(e.pending); {
		r := e.pending[i]
		if e.closed || r.ctx.Err() != nil {
			copy(e.pending[i:], e.pending[i+1:])
			e.pending[len(e.pending)-1] = nil
			e.pending = e.pending[:len(e.pending)-1]
			tag := "canceled_before_start"
			if e.closed {
				tag = "closed_before_start"
			}
			e.finishLocked(r, Outcome{Local: tag}, false)
		} else {
			i++
		}
	}
}
func normalNil(o Outcome) bool {
	return o.Result == nil && (o.Local == "canceled_before_start" || o.Local == "closed_before_start" || o.Local == "backend_admission_rejected")
}
func (e *Engine) loop() {
	defer close(e.done)
	for {
		e.mu.Lock()
		e.cancelIngressLocked()
		if e.closed && e.remaining == 0 {
			e.mu.Unlock()
			return
		}
		if !e.closed && e.remaining == 0 && len(e.pending) > 0 {
			n := e.cfg.BatchSize
			if n > len(e.pending) {
				n = len(e.pending)
			}
			batch := append([]*request(nil), e.pending[:n]...)
			left := copy(e.pending, e.pending[n:])
			clear(e.pending[left:])
			e.pending = e.pending[:left]
			e.epoch++
			d := e.controller.choose(e.cfg.Mode, e.cfg.Policy, metrics(batch, e.lastCalls, e.lastExtra), e.epoch)
			if len(e.decisions) == 256 {
				e.decisionEvictions++
				copy(e.decisions, e.decisions[1:])
				e.decisions = e.decisions[:255]
			}
			e.decisions = append(e.decisions, d)
			e.current = batch
			e.remaining = len(batch)
			e.lastCalls = 0
			e.lastExtra = 0
			b, err := e.factory(d.Selected)
			if err != nil {
				e.closed = true
				e.fatal = err
				for _, r := range batch {
					e.finishLocked(r, Outcome{Local: "backend_unavailable"}, false)
				}
				e.remaining = 0
				e.mu.Unlock()
				continue
			}
			e.currentBackend = b
			for _, r := range batch {
				r.epoch = e.epoch
				r.policy = d.Selected
				r.state = "backend"
				ch, err := b.submit(r)
				if err != nil {
					e.events <- event{r, Outcome{Local: "backend_admission_rejected"}}
					continue
				}
				go func(r *request, ch <-chan Outcome) {
					o, ok := <-ch
					if !ok {
						o = Outcome{Local: "execution_outcome_unavailable"}
					}
					e.events <- event{r, o}
				}(r, ch)
			}
		}
		e.mu.Unlock()
		select {
		case ev := <-e.events:
			e.mu.Lock()
			r, o := ev.r, ev.o
			bad := (o.Result != nil && o.Result.Status == postgres.Unknown) || (o.Result == nil && !normalNil(o))
			if bad {
				e.unresolved = true
				e.closed = true
				e.finishLocked(r, o, true)
				if e.currentBackend != nil {
					e.currentBackend.close()
				}
				for _, x := range e.current {
					if x != r {
						x.cancel()
					}
				}
			} else {
				e.finishLocked(r, o, false)
			}
			e.remaining--
			e.lastCalls++
			if o.Result != nil {
				if o.Result.AdmissionAttempts > 1 {
					e.lastExtra += o.Result.AdmissionAttempts - 1
				}
				if o.Result.BusinessAttempts > 1 {
					e.lastExtra += o.Result.BusinessAttempts - 1
				}
			}
			last := e.remaining == 0
			b := e.currentBackend
			e.mu.Unlock()
			if last && b != nil {
				err := b.shutdown(context.Background())
				e.mu.Lock()
				e.currentBackend = nil
				e.current = nil
				if err != nil {
					e.closed = true
					e.unresolved = true
					e.fatal = err
				}
				e.controller.completed++
				e.mu.Unlock()
				e.signal()
			}
		case <-e.wake:
			e.mu.Lock()
			if e.closed && e.currentBackend != nil {
				e.currentBackend.close()
				for _, r := range e.current {
					r.cancel()
				}
			}
			e.mu.Unlock()
		}
	}
}
func (e *Engine) Close() { e.mu.Lock(); e.closed = true; e.mu.Unlock(); e.signal() }
func (e *Engine) Shutdown(ctx context.Context) error {
	e.Close()
	select {
	case <-e.done:
		e.mu.Lock()
		defer e.mu.Unlock()
		if e.unresolved {
			return ErrUnresolved
		}
		return e.fatal
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (e *Engine) Snapshot() Snapshot {
	e.mu.Lock()
	defer e.mu.Unlock()
	return Snapshot{len(e.pending), e.outstanding, e.footprints, len(e.quarantine), e.remaining, e.bytes, e.epoch, e.controller.current, e.closed, append([]Decision(nil), e.decisions...), e.controller.completed, e.decisionEvictions}
}
