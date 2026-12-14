package recovery

import (
	"actionguard.dev/actionguard/postgres"
	"context"
	"errors"
	"math/rand"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/quick"
	"time"
)

func identity(n string) Identity {
	return Identity{Tenant: "tenant", Key: n, Fingerprint: "sha256:" + strings.Repeat("a", 64)}
}
func cfg() Config { return Config{Workers: 1, MaxQueued: 2, ObservationTimeout: time.Second} }
func ctx(t *testing.T) context.Context {
	t.Helper()
	c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	t.Cleanup(cancel)
	return c
}
func wait(t *testing.T, h *Handle) Observation {
	t.Helper()
	o, e := h.Wait(ctx(t))
	if e != nil {
		t.Fatal(e)
	}
	return o
}
func ack(id Identity) postgres.Result {
	return postgres.Result{Status: postgres.Replayed, Code: "acknowledged", Fingerprint: id.Fingerprint}
}
func TestClassificationFailClosed(t *testing.T) {
	id := identity("a")
	statuses := []postgres.Status{postgres.Committed, postgres.Replayed, postgres.Rejected, postgres.Stale, postgres.Aborted, postgres.Exhausted, postgres.Infrastructure, postgres.Unknown, postgres.Canceled}
	for _, s := range statuses {
		r := postgres.Result{Status: s, Code: "acknowledged", Fingerprint: id.Fingerprint}
		o := classify(id, r)
		if (o.State == ConfirmedCommitted) != (s == postgres.Replayed) || o.AutomaticExecutionAllowed {
			t.Fatal(s, o)
		}
	}
	r := ack(id)
	r.Fingerprint = identity("a").Fingerprint + "x"
	if classify(id, r).State != Unknown {
		t.Fatal("wrong fingerprint acknowledged")
	}
	r = ack(id)
	r.AutomaticRetryEligible = true
	if classify(id, r).State != Unknown {
		t.Fatal("retry flag accepted")
	}
	r = postgres.Result{Status: postgres.Rejected, Code: "request_identity_mismatch"}
	if classify(id, r).State != IdentityMismatch {
		t.Fatal("mismatch diagnostic")
	}
}
func TestBoundsAndInputValidation(t *testing.T) {
	for _, c := range []Config{{}, {Workers: 33, MaxQueued: 1, ObservationTimeout: time.Second}, {Workers: 1, MaxQueued: 1025, ObservationTimeout: time.Second}, {Workers: 1, MaxQueued: 1, ObservationTimeout: 31 * time.Second}} {
		if _, e := newWorker(c, func(context.Context, string, string, string) postgres.Result { return postgres.Result{} }); e == nil {
			t.Fatal(c)
		}
	}
	if _, e := New(nil, cfg()); e == nil {
		t.Fatal("nil authority")
	}
	w, _ := newWorker(cfg(), func(context.Context, string, string, string) postgres.Result {
		t.Error("malformed input reached authority")
		return postgres.Result{}
	})
	defer w.Shutdown(ctx(t))
	for _, id := range []Identity{{}, identity(""), {Tenant: strings.Repeat("a", 257), Key: "a", Fingerprint: identity("a").Fingerprint}, {Tenant: "tenant", Key: "a", Fingerprint: "sha256:" + strings.Repeat("A", 64)}} {
		if _, e := w.Submit(context.Background(), id); !errors.Is(e, ErrInvalid) {
			t.Fatal(id, e)
		}
	}
}
func TestShutdownDoesNotProveNativeTermination(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	w, _ := newWorker(cfg(), func(c context.Context, tenant, key, fp string) postgres.Result {
		calls.Add(1)
		close(entered)
		<-release
		return postgres.Result{Status: postgres.Replayed, Code: "acknowledged", Fingerprint: fp}
	})
	first, e := w.Submit(context.Background(), identity("first"))
	if e != nil {
		t.Fatal(e)
	}
	<-entered
	second, e := w.Submit(context.Background(), identity("second"))
	if e != nil {
		t.Fatal(e)
	}
	short, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	if e = w.Shutdown(short); !errors.Is(e, context.DeadlineExceeded) {
		t.Fatal("context-ignoring observer was declared stopped", e)
	}
	select {
	case <-first.Done():
		t.Fatal("active result forged before native return")
	default:
	}
	if w.Snapshot().Active != 1 {
		t.Fatal(w.Snapshot())
	}
	close(release)
	if e = w.Shutdown(ctx(t)); e != nil {
		t.Fatal(e)
	}
	if wait(t, first).State != ConfirmedCommitted || wait(t, second).State != Unknown || calls.Load() != 1 {
		t.Fatal("bad queued drain or discarded actual acknowledgement")
	}
	s := w.Snapshot()
	if s.Active != 0 || s.Queued != 0 || s.Completed != 2 || s.Workers != 0 {
		t.Fatal(s)
	}
}
func TestWorkerTerminationCompletesAcceptedHandles(t *testing.T) {
	for _, goexit := range []bool{false, true} {
		t.Run(map[bool]string{false: "panic", true: "goexit"}[goexit], func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			var calls atomic.Int32
			w, _ := newWorker(cfg(), func(context.Context, string, string, string) postgres.Result {
				calls.Add(1)
				close(entered)
				<-release
				if goexit {
					runtime.Goexit()
				}
				panic("controlled observer failure")
			})
			a, e := w.Submit(context.Background(), identity("a"))
			if e != nil {
				t.Fatal(e)
			}
			<-entered
			b, e := w.Submit(context.Background(), identity("b"))
			if e != nil {
				t.Fatal(e)
			}
			c, e := w.Submit(context.Background(), identity("c"))
			if e != nil {
				t.Fatal(e)
			}
			close(release)
			if e = w.Shutdown(ctx(t)); e != nil {
				t.Fatal(e)
			}
			for _, h := range []*Handle{a, b, c} {
				if o := wait(t, h); o.State != Unknown || o.AutomaticExecutionAllowed {
					t.Fatal(o)
				}
			}
			s := w.Snapshot()
			if !s.Closed || s.Active != 0 || s.Queued != 0 || s.Completed != 3 || s.Workers != 0 || calls.Load() != 1 {
				t.Fatal(s, calls.Load())
			}
			if _, e = w.Submit(context.Background(), identity("new")); !errors.Is(e, ErrClosed) {
				t.Fatal(e)
			}
		})
	}
}
func TestQueueCancellationAndBackpressure(t *testing.T) {
	c := cfg()
	c.MaxQueued = 1
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	w, _ := newWorker(c, func(context.Context, string, string, string) postgres.Result {
		calls.Add(1)
		close(entered)
		<-release
		return postgres.Result{Status: postgres.Unknown, Code: "no_committed_receipt"}
	})
	a, _ := w.Submit(context.Background(), identity("a"))
	<-entered
	b, e := w.Submit(context.Background(), identity("b"))
	if e != nil {
		t.Fatal(e)
	}
	if _, e = w.Submit(context.Background(), identity("c")); !errors.Is(e, ErrBackpressure) {
		t.Fatal(e)
	}
	b.Cancel()
	short, cancel := context.WithCancel(context.Background())
	cancel()
	if _, e = a.Wait(short); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	select {
	case <-a.Done():
		t.Fatal("Wait cancellation canceled ownership")
	default:
	}
	close(release)
	wait(t, a)
	if o := wait(t, b); o.State != Unknown || o.Code != "observation_canceled" {
		t.Fatal(o)
	}
	if calls.Load() != 1 {
		t.Fatal("queued cancellation reached native capability")
	}
	if e = w.Shutdown(ctx(t)); e != nil {
		t.Fatal(e)
	}
}
func TestConcurrentBoundedObservation(t *testing.T) {
	c := cfg()
	c.Workers = 4
	c.MaxQueued = 32
	w, _ := newWorker(c, func(context.Context, string, string, string) postgres.Result {
		return postgres.Result{Status: postgres.Unknown, Code: "no_committed_receipt"}
	})
	var wg sync.WaitGroup
	var mu sync.Mutex
	handles := []*Handle{}
	for i := 0; i < 256; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			h, e := w.Submit(context.Background(), identity("same"))
			if e == nil {
				mu.Lock()
				handles = append(handles, h)
				mu.Unlock()
			} else if !errors.Is(e, ErrBackpressure) {
				t.Error(e)
			}
		}()
	}
	wg.Wait()
	if e := w.Shutdown(ctx(t)); e != nil {
		t.Fatal(e)
	}
	for _, h := range handles {
		if o := wait(t, h); o.State != Unknown {
			t.Fatal(o)
		}
	}
	s := w.Snapshot()
	if s.Submitted != uint64(len(handles)) || s.Completed != s.Submitted || s.Active != 0 || s.Queued != 0 {
		t.Fatal(s)
	}
}
func TestRestartObservationNeverExecutes(t *testing.T) {
	var receipt atomic.Bool
	var calls atomic.Int32
	fn := func(_ context.Context, _, _, fp string) postgres.Result {
		calls.Add(1)
		if receipt.Load() {
			return postgres.Result{Status: postgres.Replayed, Code: "acknowledged", Fingerprint: fp}
		}
		return postgres.Result{Status: postgres.Unknown, Code: "reconciliation_unresolved"}
	}
	w, _ := newWorker(cfg(), fn)
	h, _ := w.Submit(context.Background(), identity("intent"))
	if wait(t, h).State != Unknown {
		t.Fatal("absence proved abort")
	}
	w.Shutdown(ctx(t))
	receipt.Store(true)
	w2, _ := newWorker(cfg(), fn)
	h, _ = w2.Submit(context.Background(), identity("intent"))
	if wait(t, h).State != ConfirmedCommitted {
		t.Fatal("committed receipt not observed")
	}
	w2.Shutdown(ctx(t))
	if calls.Load() != 2 {
		t.Fatal(calls.Load())
	}
}
func TestClassificationProperty(t *testing.T) {
	check := func(status uint8, match, acknowledged, retry bool) bool {
		id := identity("a")
		r := postgres.Result{Status: []postgres.Status{postgres.Unknown, postgres.Replayed, postgres.Committed, postgres.Aborted}[int(status)%4], Fingerprint: id.Fingerprint, AutomaticRetryEligible: retry}
		if acknowledged {
			r.Code = "acknowledged"
		}
		if !match {
			r.Fingerprint = "wrong"
		}
		o := classify(id, r)
		return !o.AutomaticExecutionAllowed && (o.State != ConfirmedCommitted || (r.Status == postgres.Replayed && match && acknowledged && !retry))
	}
	if e := quick.Check(check, &quick.Config{MaxCount: 2000, Rand: rand.New(rand.NewSource(20261211))}); e != nil {
		t.Fatal(e)
	}
}
func FuzzClassification(f *testing.F) {
	f.Add("replayed", "acknowledged", true)
	f.Add("unknown", "no_committed_receipt", false)
	f.Fuzz(func(t *testing.T, status, code string, match bool) {
		if len(status)+len(code) > 2048 {
			return
		}
		id := identity("a")
		fp := "wrong"
		if match {
			fp = id.Fingerprint
		}
		o := classify(id, postgres.Result{Status: postgres.Status(status), Code: code, Fingerprint: fp})
		if o.AutomaticExecutionAllowed {
			t.Fatal("automatic execution authorized")
		}
		if o.State == ConfirmedCommitted && (status != "replayed" || code != "acknowledged" || !match) {
			t.Fatal("false commit proof")
		}
	})
}
