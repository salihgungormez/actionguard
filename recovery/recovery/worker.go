// Package recovery observes existing durable outcomes. It never executes actions.
package recovery

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"actionguard.dev/actionguard/expr"
	"actionguard.dev/actionguard/postgres"
)

const Version = "actionguard.recovery/v1-observe-only"

var (
	ErrInvalid      = errors.New("invalid recovery configuration or identity")
	ErrClosed       = errors.New("recovery observer closed")
	ErrBackpressure = errors.New("recovery observation queue full")
)

type Identity struct {
	Tenant      string `json:"tenant"`
	Key         string `json:"key"`
	Fingerprint string `json:"fingerprint"`
}

func (i Identity) valid() bool {
	if len(i.Tenant) > 256 || len(i.Key) > 256 || len(i.Fingerprint) != 71 || !strings.HasPrefix(i.Fingerprint, "sha256:") {
		return false
	}
	if _, e := expr.Scalar(expr.ID, i.Tenant); e != nil {
		return false
	}
	if _, e := expr.Scalar(expr.ID, i.Key); e != nil {
		return false
	}
	_, e := hex.DecodeString(i.Fingerprint[7:])
	return e == nil && strings.ToLower(i.Fingerprint) == i.Fingerprint
}

type State string

const (
	ConfirmedCommitted State = "confirmed_committed"
	Unknown            State = "unknown"
	IdentityMismatch   State = "identity_mismatch"
)

type Observation struct {
	Identity      Identity        `json:"identity"`
	State         State           `json:"state"`
	Code          string          `json:"code"`
	Native        postgres.Result `json:"native"`
	QueueNS       int64           `json:"queue_ns"`
	ObservationNS int64           `json:"observation_ns"`
	// Always false: observing a receipt never authorizes business replay.
	AutomaticExecutionAllowed bool `json:"automatic_execution_allowed"`
}
type Config struct {
	Workers            int
	MaxQueued          int
	ObservationTimeout time.Duration
}
type Snapshot struct {
	Queued, Active, Workers int
	Submitted, Completed    uint64
	Closed                  bool
}
type Handle struct {
	done   chan struct{}
	cancel context.CancelFunc
	result Observation
}

func (h *Handle) Done() <-chan struct{} { return h.done }
func (h *Handle) Cancel()               { h.cancel() }
func (h *Handle) Wait(ctx context.Context) (Observation, error) {
	if ctx == nil {
		return Observation{}, ErrInvalid
	}
	select {
	case <-h.done:
		return h.result, nil
	case <-ctx.Done():
		return Observation{}, ctx.Err()
	}
}

type job struct {
	identity Identity
	ctx      context.Context
	h        *Handle
	enqueued time.Time
}
type Worker struct {
	mu                   sync.Mutex
	cfg                  Config
	reconcile            func(context.Context, string, string, string) postgres.Result
	queue                chan job
	root                 context.Context
	cancel               context.CancelFunc
	done                 chan struct{}
	remaining            atomic.Int32
	closed               bool
	active               int
	submitted, completed uint64
}

func New(db *postgres.DB, c Config) (*Worker, error) {
	if db == nil {
		return nil, ErrInvalid
	}
	return newWorker(c, db.Reconcile)
}
func newWorker(c Config, fn func(context.Context, string, string, string) postgres.Result) (*Worker, error) {
	if c.Workers < 1 || c.Workers > 32 || c.MaxQueued < 1 || c.MaxQueued > 1024 || c.ObservationTimeout < time.Millisecond || c.ObservationTimeout > 30*time.Second || fn == nil {
		return nil, ErrInvalid
	}
	ctx, cancel := context.WithCancel(context.Background())
	w := &Worker{cfg: c, reconcile: fn, queue: make(chan job, c.MaxQueued), root: ctx, cancel: cancel, done: make(chan struct{})}
	w.remaining.Store(int32(c.Workers))
	for i := 0; i < c.Workers; i++ {
		go w.run()
	}
	return w, nil
}
func (w *Worker) Submit(ctx context.Context, id Identity) (*Handle, error) {
	if ctx == nil || !id.valid() {
		return nil, ErrInvalid
	}
	if e := ctx.Err(); e != nil {
		return nil, e
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil, ErrClosed
	}
	child, cancel := context.WithCancel(ctx)
	h := &Handle{done: make(chan struct{}), cancel: cancel}
	j := job{id, child, h, time.Now()}
	select {
	case w.queue <- j:
		w.submitted++
		return h, nil
	default:
		cancel()
		return nil, ErrBackpressure
	}
}
func classify(id Identity, r postgres.Result) Observation {
	out := Observation{Identity: id, State: Unknown, Code: "unresolved", Native: r}
	if r.Status == postgres.Replayed && r.Code == "acknowledged" && r.Fingerprint == id.Fingerprint && !r.AutomaticRetryEligible {
		out.State = ConfirmedCommitted
		out.Code = "durable_committed_receipt"
	}
	if r.Status == postgres.Rejected && r.Code == "request_identity_mismatch" {
		out.State = IdentityMismatch
		out.Code = "identity_mismatch"
	}
	return out
}
func (w *Worker) observe(j job) (out Observation, panicked bool) {
	started := time.Now()
	out = Observation{Identity: j.identity, State: Unknown, Code: "observation_canceled", QueueNS: started.Sub(j.enqueued).Nanoseconds()}
	if j.ctx.Err() != nil || w.root.Err() != nil {
		return out, false
	}
	ctx, cancel := context.WithTimeout(j.ctx, w.cfg.ObservationTimeout)
	stop := context.AfterFunc(w.root, cancel)
	defer func() {
		stop()
		cancel()
		out.ObservationNS = time.Since(started).Nanoseconds()
		if recover() != nil {
			out = Observation{Identity: j.identity, State: Unknown, Code: "observer_panic", QueueNS: started.Sub(j.enqueued).Nanoseconds(), ObservationNS: time.Since(started).Nanoseconds()}
			panicked = true
		}
	}()
	if w.root.Err() != nil {
		cancel()
	}
	r := w.reconcile(ctx, j.identity.Tenant, j.identity.Key, j.identity.Fingerprint)
	out = classify(j.identity, r)
	out.QueueNS = started.Sub(j.enqueued).Nanoseconds()
	return out, false
}

// finish is called exactly once by the native queue owner, including termination.
func (w *Worker) finish(j job, out Observation, claimed bool) {
	j.h.cancel()
	w.mu.Lock()
	if claimed {
		w.active--
	}
	w.completed++
	w.mu.Unlock()
	j.h.result = out
	close(j.h.done)
}
func (w *Worker) runJob(j job) {
	returned := false
	var out Observation
	defer func() {
		if !returned {
			w.Close()
			out = Observation{Identity: j.identity, State: Unknown, Code: "observer_terminated", QueueNS: time.Since(j.enqueued).Nanoseconds()}
		}
		w.finish(j, out, true)
	}()
	var panicked bool
	out, panicked = w.observe(j)
	if panicked {
		w.Close()
	}
	returned = true
}
func (w *Worker) run() {
	defer func() {
		if w.remaining.Add(-1) == 0 {
			// Goexit can terminate the final worker. Admission was closed by runJob;
			// complete every remaining volatile job as Unknown, without database work.
			for j := range w.queue {
				w.finish(j, Observation{Identity: j.identity, State: Unknown, Code: "observer_stopped", QueueNS: time.Since(j.enqueued).Nanoseconds()}, false)
			}
			close(w.done)
		}
	}()
	for j := range w.queue {
		w.mu.Lock()
		w.active++
		w.mu.Unlock()
		w.runJob(j)
	}
}
func (w *Worker) Close() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.closed {
		w.closed = true
		close(w.queue)
		w.cancel()
	}
}
func (w *Worker) Shutdown(ctx context.Context) error {
	if ctx == nil {
		return ErrInvalid
	}
	w.Close()
	select {
	case <-w.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (w *Worker) Snapshot() Snapshot {
	w.mu.Lock()
	defer w.mu.Unlock()
	return Snapshot{Queued: len(w.queue), Active: w.active, Workers: int(w.remaining.Load()), Submitted: w.submitted, Completed: w.completed, Closed: w.closed}
}
