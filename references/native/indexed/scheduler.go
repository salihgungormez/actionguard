// Package scheduler implements bounded process-local experimental admission.
// It does not own database correctness or retry uncertain execution outcomes.
package indexed

import (
	"actionguard.dev/actionguard/compiler"
	"actionguard.dev/actionguard/conflict"
	"actionguard.dev/actionguard/postgres"
	"context"
	"errors"
	"math"
	"reflect"
	"sync"
	"time"
)

type Protocol string

const (
	V1 Protocol = "v1"
	V2 Protocol = "v2"
)

var (
	ErrInvalid      = errors.New("invalid scheduler configuration or preparation")
	ErrClosed       = errors.New("scheduler closed")
	ErrBackpressure = errors.New("scheduler capacity exhausted")
	ErrUnresolved   = errors.New("execution outcome unavailable; ownership quarantined")
)

type Strategy string

const (
	Pairwise Strategy = "pairwise"
	Indexed  Strategy = "indexed"
)

type IndexBudget struct{ Records, KeyBytes, ProbeWork int }

type Config struct {
	Strategy           Strategy
	IndexBudget        IndexBudget
	Workers, MaxQueued int
	MaxChargedBytes    int64
	MaxFootprints      int
	Protocol           Protocol
	Policy             postgres.RetryPolicy
}

// Prepared is opaque and derived from identical binding inputs. Caller-owned
// preparations and shared executor/pool memory are outside scheduler queue caps.
type Prepared struct {
	bound      *postgres.Bound
	action     *conflict.Action
	charge     int64
	footprints int
}

func Prepare(plan *postgres.Plan, program *compiler.Program, input []byte, tenant, key string) (*Prepared, error) {
	if plan == nil || program == nil || len(input) > 256*1024 || len(tenant) > 256 || len(key) > 256 {
		return nil, ErrInvalid
	}
	data := append([]byte(nil), input...)
	bound, err := plan.Bind(data, tenant, key)
	if err != nil {
		return nil, err
	}
	t, err := conflict.FromPlan(plan, program)
	if err != nil {
		return nil, err
	}
	a, err := t.Bind(data, tenant, key)
	if err != nil {
		return nil, err
	}
	n := len(data) + len(a.Canonical()) + len(plan.Explain()) + len(program.Canonical())
	fp := len(a.Footprints())
	if n > 256*1024 || fp > 64 {
		return nil, ErrInvalid
	}
	return &Prepared{bound, a, 8192 + int64(n)*16 + int64(fp)*512, fp}, nil
}

type Outcome struct {
	Local       string           `json:"local"`
	Result      *postgres.Result `json:"result,omitempty"`
	QueueNS     int64            `json:"queue_ns"`
	ExecutionNS int64            `json:"execution_ns"`
}
type Handle struct {
	done    chan struct{}
	outcome Outcome
	seq     uint64
	s       *Scheduler
	e       *entry
}

func (h *Handle) Sequence() uint64      { return h.seq }
func (h *Handle) Done() <-chan struct{} { return h.done }

// Wait's context affects waiting only. Cancel explicitly cancels submitted work.
func (h *Handle) Wait(ctx context.Context) (Outcome, error) {
	select {
	case <-h.done:
		o := h.outcome
		if o.Result != nil {
			r := *o.Result
			o.Result = &r
		}
		return o, nil
	case <-ctx.Done():
		return Outcome{}, ctx.Err()
	}
}
func (h *Handle) Cancel() {
	h.s.mu.Lock()
	defer h.s.mu.Unlock()
	if h.e != nil {
		h.e.cancel()
		h.s.cancelLocked(h.e)
		h.s.dispatchLocked()
		h.s.signalLocked()
	}
}

type entry struct {
	seq              uint64
	p                *Prepared
	ctx              context.Context
	cancel           context.CancelFunc
	state            string
	h                *Handle
	arrived, started time.Time
}
type Snapshot struct {
	Queued, Active, Quarantined, Workers int
	ChargedBytes                         int64
	Footprints                           int
	Accepted, Completed, Backpressured   uint64
	Closed                               bool
}
type Scheduler struct {
	auditIndex                                  func(string, *scanPass, *scopeIndex, *entry)
	auditDecision                               func([]*entry, *entry, bool)
	indexStats                                  IndexStats
	mu                                          sync.Mutex
	cond                                        *sync.Cond
	cfg                                         Config
	queue, active                               []*entry
	next                                        uint64
	bytes                                       int64
	footprints                                  int
	closed, unresolved                          bool
	remaining                                   int
	accepted, completed, backpressured          uint64
	wake, monitorStop, monitorDone, workersDone chan struct{}
	execute                                     func(context.Context, *postgres.Bound, postgres.RetryPolicy) postgres.Result // private test seam, public New fixes the sealed method
	observe                                     func(string, *entry)                                                         // private deterministic-test observer, under lock
}

func New(db *postgres.DB, c Config) (*Scheduler, error) {
	if db == nil {
		return nil, ErrInvalid
	}
	switch c.Protocol {
	case V1:
		return newScheduler(c, db.Execute)
	case V2:
		return newScheduler(c, db.ExecuteAdmissionV2)
	default:
		return nil, ErrInvalid
	}
}
func newScheduler(c Config, fn func(context.Context, *postgres.Bound, postgres.RetryPolicy) postgres.Result) (*Scheduler, error) {
	if (c.Strategy != "" && c.Strategy != Pairwise && c.Strategy != Indexed) || c.IndexBudget.Records < 0 || c.IndexBudget.KeyBytes < 0 || c.IndexBudget.ProbeWork < 0 || c.IndexBudget.Records > 131072 || c.IndexBudget.KeyBytes > 32*1024*1024 || c.IndexBudget.ProbeWork > 10000000 || c.Workers < 1 || c.Workers > 256 || c.MaxQueued < 0 || c.MaxQueued > 4096 || c.MaxChargedBytes < 8192 || c.MaxChargedBytes > 128*1024*1024 || c.MaxFootprints < 1 || c.MaxFootprints > 65536 || fn == nil || c.Policy.MaxAttempts < 0 || c.Policy.MaxAttempts > 20 || c.Policy.Backoff < 0 || c.Policy.Backoff > time.Second || (c.Protocol != V1 && c.Protocol != V2) {
		return nil, ErrInvalid
	}
	s := &Scheduler{cfg: c, queue: make([]*entry, 0, c.MaxQueued+1), active: make([]*entry, 0, c.Workers), remaining: c.Workers, execute: fn, wake: make(chan struct{}, 1), monitorStop: make(chan struct{}), monitorDone: make(chan struct{}), workersDone: make(chan struct{})}
	s.cond = sync.NewCond(&s.mu)
	for i := 0; i < c.Workers; i++ {
		go s.worker()
	}
	go s.monitor()
	return s, nil
}
func (s *Scheduler) Submit(ctx context.Context, p *Prepared) (*Handle, error) {
	if ctx == nil || p == nil || p.action == nil || p.bound == nil {
		return nil, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}
	if s.next == math.MaxUint64 || p.charge > s.cfg.MaxChargedBytes-s.bytes || p.footprints > s.cfg.MaxFootprints-s.footprints || (len(s.queue) > 0 && len(s.queue) >= s.cfg.MaxQueued) || (len(s.queue) >= s.cfg.MaxQueued && len(s.active) >= s.cfg.Workers) {
		return nil, s.pressureLocked()
	}
	s.next++
	child, cancel := context.WithCancel(ctx)
	e := &entry{seq: s.next, p: p, ctx: child, cancel: cancel, state: "queued", arrived: time.Now()}
	h := &Handle{done: make(chan struct{}), seq: e.seq, s: s, e: e}
	e.h = h
	s.bytes += p.charge
	s.footprints += p.footprints
	s.queue = append(s.queue, e)
	s.dispatchLocked()
	if e.state == "queued" && len(s.queue) > s.cfg.MaxQueued {
		s.removeQueueLocked(e)
		s.unchargeLocked(e)
		cancel()
		h.e = nil
		return nil, s.pressureLocked()
	}
	s.accepted++
	s.signalLocked()
	return h, nil
}
func (s *Scheduler) pressureLocked() error { s.backpressured++; return ErrBackpressure }
func dependency(a, b *entry) bool {
	return conflict.Classify(a.p.action, b.p.action).Class != conflict.Independent
}
func (s *Scheduler) dispatchLocked() {
	if s.closed {
		return
	}
	kept := s.queue[:0]
	pass := newPass(s)
	for _, e := range s.queue {
		if e.ctx.Err() != nil {
			s.finishLocked(e, Outcome{Local: "canceled_before_start"})
			continue
		}
		eligible := len(s.active) < s.cfg.Workers
		if eligible {
			eligible = !pass.blocks(s.active, e, true) && !pass.blocks(kept, e, false)
		}
		if eligible {
			e.state = "dispatched"
			s.active = append(s.active, e)
			pass.append(e, true)
			if s.observe != nil {
				s.observe("dispatch", e)
			}
		} else {
			kept = append(kept, e)
			pass.append(e, false)
		}
	}
	for i := len(kept); i < len(s.queue); i++ {
		s.queue[i] = nil
	}
	s.queue = kept
	s.cond.Broadcast()
}
func (s *Scheduler) removeQueueLocked(e *entry) {
	for i, x := range s.queue {
		if x == e {
			copy(s.queue[i:], s.queue[i+1:])
			s.queue[len(s.queue)-1] = nil
			s.queue = s.queue[:len(s.queue)-1]
			return
		}
	}
}
func (s *Scheduler) removeActiveLocked(e *entry) {
	for i, x := range s.active {
		if x == e {
			copy(s.active[i:], s.active[i+1:])
			s.active[len(s.active)-1] = nil
			s.active = s.active[:len(s.active)-1]
			return
		}
	}
}
func (s *Scheduler) unchargeLocked(e *entry) {
	s.bytes -= e.p.charge
	s.footprints -= e.p.footprints
	e.p = nil
}
func (s *Scheduler) finishLocked(e *entry, o Outcome) {
	e.state = "finished"
	e.cancel()
	s.unchargeLocked(e)
	e.h.outcome = o
	e.h.e = nil
	e.ctx = nil
	e.cancel = nil
	s.completed++
	close(e.h.done)
}
func (s *Scheduler) cancelLocked(e *entry) {
	switch e.state {
	case "queued":
		s.removeQueueLocked(e)
		s.finishLocked(e, Outcome{Local: "canceled_before_start"})
	case "dispatched":
		s.removeActiveLocked(e)
		s.finishLocked(e, Outcome{Local: "canceled_before_start"})
	}
}
func (s *Scheduler) signalLocked() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}
func (s *Scheduler) monitor() {
	defer close(s.monitorDone)
	for {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return
		}
		for i := 0; i < len(s.queue); {
			e := s.queue[i]
			if e.ctx.Err() != nil {
				s.cancelLocked(e)
			} else {
				i++
			}
		}
		for i := 0; i < len(s.active); {
			e := s.active[i]
			if e.state == "dispatched" && e.ctx.Err() != nil {
				s.cancelLocked(e)
			} else {
				i++
			}
		}
		s.dispatchLocked()
		cases := make([]reflect.SelectCase, 0, len(s.queue)+len(s.active)+2)
		cases = append(cases, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(s.monitorStop)}, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(s.wake)})
		for _, e := range s.queue {
			cases = append(cases, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(e.ctx.Done())})
		}
		for _, e := range s.active {
			if e.state == "dispatched" {
				cases = append(cases, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(e.ctx.Done())})
			}
		}
		s.mu.Unlock()
		i, _, _ := reflect.Select(cases)
		if i == 0 {
			return
		}
	}
}
func (s *Scheduler) worker() {
	defer func() {
		s.mu.Lock()
		s.remaining--
		if s.remaining == 0 {
			close(s.workersDone)
		}
		s.mu.Unlock()
	}()
	for {
		s.mu.Lock()
		var e *entry
		for e == nil {
			changed := false
			for _, a := range s.active {
				if a.state == "dispatched" {
					if a.ctx.Err() != nil {
						s.cancelLocked(a)
						s.dispatchLocked()
						changed = true
						break
					}
					e = a
					break
				}
			}
			if e != nil {
				break
			}
			if changed {
				continue
			}
			if s.closed {
				s.mu.Unlock()
				return
			}
			s.cond.Wait()
		}
		e.state = "executing"
		e.started = time.Now()
		if s.observe != nil {
			s.observe("claim", e)
		}
		s.mu.Unlock()
		s.invoke(e)
	}
}
func (s *Scheduler) invoke(e *entry) {
	returned := false
	defer func() {
		if !returned {
			_ = recover()
			s.mu.Lock()
			e.state = "quarantined"
			s.unresolved = true
			e.h.outcome = Outcome{Local: "execution_outcome_unavailable", QueueNS: e.started.Sub(e.arrived).Nanoseconds(), ExecutionNS: time.Since(e.started).Nanoseconds()}
			e.h.e = nil
			close(e.h.done)
			s.closeLocked()
			s.mu.Unlock()
		}
	}()
	r := s.execute(e.ctx, e.p.bound, s.cfg.Policy)
	returned = true
	s.mu.Lock()
	s.removeActiveLocked(e)
	s.finishLocked(e, Outcome{Local: "returned", Result: &r, QueueNS: e.started.Sub(e.arrived).Nanoseconds(), ExecutionNS: time.Since(e.started).Nanoseconds()})
	s.dispatchLocked()
	s.signalLocked()
	s.mu.Unlock()
}
func (s *Scheduler) closeLocked() {
	if s.closed {
		return
	}
	s.closed = true
	close(s.monitorStop)
	for _, e := range s.queue {
		s.finishLocked(e, Outcome{Local: "closed_before_start"})
	}
	for i := range s.queue {
		s.queue[i] = nil
	}
	s.queue = s.queue[:0]
	for i := 0; i < len(s.active); {
		e := s.active[i]
		if e.state == "dispatched" {
			s.removeActiveLocked(e)
			s.finishLocked(e, Outcome{Local: "closed_before_start"})
		} else {
			e.cancel()
			i++
		}
	}
	s.cond.Broadcast()
}
func (s *Scheduler) Close() { s.mu.Lock(); defer s.mu.Unlock(); s.closeLocked() }
func (s *Scheduler) Shutdown(ctx context.Context) error {
	s.Close()
	select {
	case <-s.workersDone:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-s.monitorDone:
	case <-ctx.Done():
		return ctx.Err()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.unresolved {
		return ErrUnresolved
	}
	return nil
}
func (s *Scheduler) Snapshot() Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	q := 0
	for _, e := range s.active {
		if e.state == "quarantined" {
			q++
		}
	}
	return Snapshot{Queued: len(s.queue), Active: len(s.active), Quarantined: q, Workers: s.remaining, ChargedBytes: s.bytes, Footprints: s.footprints, Accepted: s.accepted, Completed: s.completed, Backpressured: s.backpressured, Closed: s.closed}
}
func Direct(ctx context.Context, db *postgres.DB, p *Prepared, protocol Protocol, policy postgres.RetryPolicy) (postgres.Result, error) {
	if db == nil || p == nil {
		return postgres.Result{}, ErrInvalid
	}
	switch protocol {
	case V1:
		return db.Execute(ctx, p.bound, policy), nil
	case V2:
		return db.ExecuteAdmissionV2(ctx, p.bound, policy), nil
	default:
		return postgres.Result{}, ErrInvalid
	}
}
