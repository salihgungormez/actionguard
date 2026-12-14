package indexed

import (
	"actionguard.dev/actionguard/catalog"
	"actionguard.dev/actionguard/compiler"
	"actionguard.dev/actionguard/conflict"
	"actionguard.dev/actionguard/contract"
	"actionguard.dev/actionguard/expr"
	"actionguard.dev/actionguard/postgres"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/quick"
	"time"
)

func lit(ty expr.Type, s string) expr.Source { return expr.Source{Op: "literal", Type: ty, Value: &s} }
func prep(t testing.TB, key, request string, keys ...string) *Prepared {
	t.Helper()
	max := "1000"
	ops := []contract.Operation{}
	for _, k := range append([]string{key}, keys...) {
		delta := lit(expr.Int, "1")
		ops = append(ops, contract.Operation{Kind: "add_counter", Resource: "credits", Keys: []expr.Source{lit(expr.ID, k)}, Delta: &delta})
	}
	src := contract.Source{Language: contract.Language, Name: "sched", Version: "1", Catalog: "inkwise", CatalogVersion: "1", Parameters: []contract.Parameter{}, Resources: []contract.Resource{{Name: "credits", Kind: "counter", KeyArity: 1}}, Invariants: []contract.Invariant{{Kind: "bounded_counter", Resource: "credits", Max: &max}}, Operations: ops}
	raw, _ := json.Marshal(src)
	p, di := compiler.Compile(raw)
	if len(di) > 0 {
		t.Fatal(di)
	}
	d, e := catalog.New(catalog.Definition{Name: "inkwise", ID: "test", Version: "1", Resources: []catalog.Resource{{Name: "credits", ID: "credits", Kind: "counter", KeyArity: 1, Max: max}}})
	if e != nil {
		t.Fatal(e)
	}
	v, e := conflict.NewTemplate(p, d, conflict.Context{DatabaseIdentity: "123:456", Epoch: 1, SchemaDigest: catalog.Digest("schema", nil)})
	if e != nil {
		t.Fatal(e)
	}
	a, e := v.Bind([]byte("{}"), "tenant", request)
	if e != nil {
		t.Fatal(e)
	}
	return &Prepared{bound: &postgres.Bound{}, action: a, charge: 16384, footprints: len(ops)}
}
func config() Config {
	return Config{Strategy: Indexed, IndexBudget: IndexBudget{Records: 131072, KeyBytes: 32 * 1024 * 1024, ProbeWork: 10000000}, Workers: 2, MaxQueued: 64, MaxChargedBytes: 32 * 1024 * 1024, MaxFootprints: 4096, Protocol: V1, Policy: postgres.RetryPolicy{MaxAttempts: 20}}
}
func testctx(t testing.TB) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}
func submit(t testing.TB, s *Scheduler, ctx context.Context, p *Prepared) *Handle {
	t.Helper()
	h, e := s.Submit(ctx, p)
	if e != nil {
		t.Fatal(e)
	}
	return h
}
func wait(t testing.TB, ctx context.Context, h *Handle) Outcome {
	t.Helper()
	o, e := h.Wait(ctx)
	if e != nil {
		t.Fatal(e)
	}
	return o
}
func shutdown(t testing.TB, s *Scheduler) {
	t.Helper()
	if e := s.Shutdown(testctx(t)); e != nil {
		t.Fatal(e)
	}
}
func recv(t testing.TB, ctx context.Context, ch <-chan *postgres.Bound) *postgres.Bound {
	t.Helper()
	select {
	case p := <-ch:
		return p
	case <-ctx.Done():
		t.Fatal("barrier", ctx.Err())
		return nil
	}
}
func TestConflictFIFOAndIndependentBypass(t *testing.T) {
	ctx := testctx(t)
	started := make(chan *postgres.Bound, 32)
	ps := []*Prepared{prep(t, "a", "first"), prep(t, "a", "older", "b"), prep(t, "b", "younger"), prep(t, "c", "independent")}
	release := map[*postgres.Bound]chan struct{}{}
	for _, p := range ps {
		release[p.bound] = make(chan struct{})
	}
	s, e := newScheduler(config(), func(ctx context.Context, b *postgres.Bound, _ postgres.RetryPolicy) postgres.Result {
		started <- b
		<-release[b]
		return postgres.Result{Status: postgres.Committed}
	})
	if e != nil {
		t.Fatal(e)
	}
	h0 := submit(t, s, ctx, ps[0])
	if recv(t, ctx, started) != ps[0].bound {
		t.Fatal("start")
	}
	h1 := submit(t, s, ctx, ps[1])
	h2 := submit(t, s, ctx, ps[2])
	h3 := submit(t, s, ctx, ps[3])
	if recv(t, ctx, started) != ps[3].bound {
		t.Fatal("independent cannot bypass")
	}
	// Continuous younger conflicts cannot consume the older waiter's reserved b.
	for i := 0; i < 32; i++ {
		h := submit(t, s, ctx, prep(t, "b", fmt.Sprintf("arrival_%d", i)))
		h.Cancel()
		if wait(t, ctx, h).Local != "canceled_before_start" {
			t.Fatal("younger overtook")
		}
	}
	close(release[ps[3].bound])
	wait(t, ctx, h3)
	if s.Snapshot().Queued != 2 {
		t.Fatal(s.Snapshot())
	}
	close(release[ps[0].bound])
	wait(t, ctx, h0)
	if recv(t, ctx, started) != ps[1].bound {
		t.Fatal("older starvation")
	}
	close(release[ps[1].bound])
	wait(t, ctx, h1)
	if recv(t, ctx, started) != ps[2].bound {
		t.Fatal("younger progress")
	}
	close(release[ps[2].bound])
	wait(t, ctx, h2)
	shutdown(t, s)
	if x := s.Snapshot(); x.ChargedBytes != 0 || x.Footprints != 0 || x.Active != 0 {
		t.Fatal(x)
	}
}
func TestQueuedContextCancellationWithoutExecutorProgress(t *testing.T) {
	ctx := testctx(t)
	started := make(chan *postgres.Bound, 1)
	release := make(chan struct{})
	s, _ := newScheduler(config(), func(context.Context, *postgres.Bound, postgres.RetryPolicy) postgres.Result {
		started <- nil
		<-release
		return postgres.Result{Status: postgres.Unknown, Code: "commit_outcome_unknown"}
	})
	h := submit(t, s, ctx, prep(t, "a", "running"))
	recv(t, ctx, started)
	qctx, cancel := context.WithCancel(ctx)
	q := submit(t, s, qctx, prep(t, "a", "queued"))
	cancel()
	if wait(t, ctx, q).Local != "canceled_before_start" {
		t.Fatal("queued cancel did not progress")
	}
	h.Cancel()
	if s.Snapshot().Active != 1 {
		t.Fatal("premature release")
	}
	stop, c := context.WithCancel(ctx)
	c()
	if !errors.Is(s.Shutdown(stop), context.Canceled) {
		t.Fatal("shutdown must report outstanding worker")
	}
	close(release)
	if o := wait(t, ctx, h); o.Result == nil || o.Result.Status != postgres.Unknown {
		t.Fatal(o)
	}
	shutdown(t, s)
}
func TestWorkerFailureQuarantines(t *testing.T) {
	for _, mode := range []string{"panic", "goexit"} {
		t.Run(mode, func(t *testing.T) {
			ctx := testctx(t)
			s, _ := newScheduler(config(), func(context.Context, *postgres.Bound, postgres.RetryPolicy) postgres.Result {
				if mode == "goexit" {
					runtime.Goexit()
				}
				panic("test controlled worker failure")
			})
			h := submit(t, s, ctx, prep(t, "a", "failed"))
			o := wait(t, ctx, h)
			if o.Local != "execution_outcome_unavailable" || o.Result != nil {
				t.Fatal(o)
			}
			if !errors.Is(s.Shutdown(ctx), ErrUnresolved) {
				t.Fatal("quarantine lost")
			}
			x := s.Snapshot()
			if !x.Closed || x.Quarantined != 1 || x.ChargedBytes == 0 {
				t.Fatal(x)
			}
		})
	}
}
func TestResultPassThroughNoSchedulerRetry(t *testing.T) {
	ctx := testctx(t)
	var calls atomic.Int64
	r := postgres.Result{Status: postgres.Unknown, Code: "commit_outcome_unknown", SQLState: "08006", AdmissionAttempts: 7, BusinessAttempts: 9, Fingerprint: "retained"}
	s, _ := newScheduler(config(), func(context.Context, *postgres.Bound, postgres.RetryPolicy) postgres.Result { calls.Add(1); return r })
	p := prep(t, "a", "duplicate")
	h := submit(t, s, ctx, p)
	o := wait(t, ctx, h)
	if *o.Result != r {
		t.Fatal(o)
	}
	o.Result.Code = "caller mutation"
	if *wait(t, ctx, h).Result != r {
		t.Fatal("mutable result")
	}
	wait(t, ctx, submit(t, s, ctx, p))
	shutdown(t, s)
	if calls.Load() != 2 {
		t.Fatal("scheduler retries", calls.Load())
	}
}
func TestQueueAndChargeBounds(t *testing.T) {
	ctx := testctx(t)
	release := make(chan struct{})
	started := make(chan *postgres.Bound, 1)
	c := config()
	c.Workers = 1
	c.MaxQueued = 1
	c.MaxChargedBytes = 32768
	c.MaxFootprints = 2
	s, _ := newScheduler(c, func(context.Context, *postgres.Bound, postgres.RetryPolicy) postgres.Result {
		started <- nil
		<-release
		return postgres.Result{Status: postgres.Committed}
	})
	h := submit(t, s, ctx, prep(t, "a", "one"))
	recv(t, ctx, started)
	q := submit(t, s, ctx, prep(t, "b", "two"))
	if _, e := s.Submit(ctx, prep(t, "c", "three")); !errors.Is(e, ErrBackpressure) {
		t.Fatal(e)
	}
	q.Cancel()
	wait(t, ctx, q)
	if s.Snapshot().ChargedBytes != 16384 {
		t.Fatal(s.Snapshot())
	}
	close(release)
	wait(t, ctx, h)
	shutdown(t, s)
}
func TestConcurrentPropertyOracle(t *testing.T) {
	prop := func(seed uint16) bool {
		ctx := testctx(t)
		rng := rand.New(rand.NewSource(int64(seed)))
		ps := make([]*Prepared, 24)
		keys := map[*postgres.Bound]map[string]bool{}
		ids := map[*postgres.Bound]string{}
		for i := range ps {
			k := fmt.Sprintf("key_%d", rng.Intn(5))
			id := fmt.Sprintf("request_%d", i)
			if i%6 == 0 {
				id = "duplicate"
			}
			ps[i] = prep(t, k, id)
			keys[ps[i].bound] = map[string]bool{k: true}
			ids[ps[i].bound] = id
		}
		var mu sync.Mutex
		counts := map[*postgres.Bound]int{}
		s, _ := newScheduler(config(), func(context.Context, *postgres.Bound, postgres.RetryPolicy) postgres.Result {
			runtime.Gosched()
			return postgres.Result{Status: postgres.Committed}
		})
		// Oracle uses original generated keys/identities, not Classify or scheduler dependency().
		overlaps := func(a, b *entry) bool {
			if ids[a.p.bound] == ids[b.p.bound] {
				return true
			}
			for k := range keys[a.p.bound] {
				if keys[b.p.bound][k] {
					return true
				}
			}
			return false
		}
		bad := false
		s.mu.Lock()
		s.observe = func(kind string, e *entry) {
			if kind == "claim" {
				mu.Lock()
				counts[e.p.bound]++
				mu.Unlock()
			}
			if kind == "dispatch" {
				for _, a := range s.active {
					if a != e && overlaps(a, e) {
						bad = true
					}
				}
				for _, q := range s.queue {
					if q.seq < e.seq && q.state == "queued" && overlaps(q, e) {
						bad = true
					}
				}
			}
		}
		s.mu.Unlock()
		hs := make([]*Handle, len(ps))
		var wg sync.WaitGroup
		var errFlag atomic.Bool
		for i, p := range ps {
			wg.Add(1)
			go func(i int, p *Prepared) {
				defer wg.Done()
				h, e := s.Submit(ctx, p)
				if e != nil {
					errFlag.Store(true)
					return
				}
				hs[i] = h
			}(i, p)
		}
		wg.Wait()
		for _, h := range hs {
			if h != nil {
				wait(t, ctx, h)
			}
		}
		shutdown(t, s)
		for _, p := range ps {
			if counts[p.bound] != 1 {
				bad = true
			}
		}
		return !bad && !errFlag.Load() && s.Snapshot().ChargedBytes == 0
	}
	if err := quick.Check(prop, &quick.Config{MaxCount: 40, Rand: rand.New(rand.NewSource(20261211))}); err != nil {
		t.Fatal(err)
	}
}
func FuzzCancelAndClose(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 32 {
			return
		}
		ctx := testctx(t)
		s, _ := newScheduler(config(), func(ctx context.Context, _ *postgres.Bound, _ postgres.RetryPolicy) postgres.Result {
			return postgres.Result{Status: postgres.Aborted, SQLState: "40001"}
		})
		p := prep(t, "a", "same")
		for _, x := range data {
			h, e := s.Submit(ctx, p)
			if e == nil {
				if x%2 == 0 {
					h.Cancel()
				}
				wait(t, ctx, h)
			}
			if x%7 == 0 {
				s.Close()
			}
		}
		shutdown(t, s)
		if x := s.Snapshot(); x.Active != 0 || x.Queued != 0 || x.ChargedBytes != 0 {
			t.Fatal(x)
		}
	})
}

// Reproduce the lost self-wakeup: canceling a dispatched slot must re-scan other
// dispatched entries before cond.Wait, with no monitor or future producer to help.
func TestCanceledDispatchRescansBeforeWait(t *testing.T) {
	ctx := testctx(t)
	c := config()
	s := &Scheduler{cfg: c, remaining: 1, wake: make(chan struct{}, 1), monitorStop: make(chan struct{}), monitorDone: make(chan struct{}), workersDone: make(chan struct{})}
	close(s.monitorDone)
	s.cond = sync.NewCond(&s.mu)
	s.execute = func(context.Context, *postgres.Bound, postgres.RetryPolicy) postgres.Result {
		return postgres.Result{Status: postgres.Committed}
	}
	hs := []*Handle{}
	for i := 0; i < 2; i++ {
		cc, cancel := context.WithCancel(ctx)
		p := prep(t, fmt.Sprintf("key_%d", i), fmt.Sprintf("request_%d", i))
		e := &entry{seq: uint64(i + 1), p: p, ctx: cc, cancel: cancel, state: "dispatched", arrived: time.Now()}
		h := &Handle{done: make(chan struct{}), s: s, e: e}
		e.h = h
		s.active = append(s.active, e)
		s.bytes += p.charge
		s.footprints += p.footprints
		hs = append(hs, h)
		if i == 0 {
			cancel()
		}
	}
	go s.worker()
	if wait(t, ctx, hs[0]).Local != "canceled_before_start" {
		t.Fatal("cancel")
	}
	if wait(t, ctx, hs[1]).Result.Status != postgres.Committed {
		t.Fatal("lost wakeup")
	}
	shutdown(t, s)
}
func TestNoQueueModeAndSequenceOverflow(t *testing.T) {
	ctx := testctx(t)
	c := config()
	c.MaxQueued = 0
	c.Workers = 1
	barrier := make(chan struct{})
	started := make(chan *postgres.Bound, 1)
	s, _ := newScheduler(c, func(context.Context, *postgres.Bound, postgres.RetryPolicy) postgres.Result {
		started <- nil
		<-barrier
		return postgres.Result{Status: postgres.Committed}
	})
	h := submit(t, s, ctx, prep(t, "a", "one"))
	recv(t, ctx, started)
	if _, e := s.Submit(ctx, prep(t, "b", "two")); !errors.Is(e, ErrBackpressure) {
		t.Fatal(e)
	}
	close(barrier)
	wait(t, ctx, h)
	s.mu.Lock()
	s.next = ^uint64(0)
	s.mu.Unlock()
	if _, e := s.Submit(ctx, prep(t, "a", "overflow")); !errors.Is(e, ErrBackpressure) {
		t.Fatal(e)
	}
	shutdown(t, s)
}
func rangePrep(t testing.TB, start, end int, request string, epoch int64) *Prepared {
	t.Helper()
	a, b := lit(expr.Instant, fmt.Sprintf("2026-12-11T10:%02d:00Z", start)), lit(expr.Instant, fmt.Sprintf("2026-12-11T10:%02d:00Z", end))
	src := contract.Source{Language: contract.Language, Name: "sched", Version: "1", Catalog: "inkwise", CatalogVersion: "1", Parameters: []contract.Parameter{}, Resources: []contract.Resource{{Name: "calendar", Kind: "reservations", KeyArity: 1}}, Invariants: []contract.Invariant{{Kind: "non_overlapping", Resource: "calendar"}}, Operations: []contract.Operation{{Kind: "reserve_interval", Resource: "calendar", Keys: []expr.Source{lit(expr.ID, "artist")}, Start: &a, End: &b}}}
	raw, _ := json.Marshal(src)
	p, di := compiler.Compile(raw)
	if len(di) > 0 {
		t.Fatal(di)
	}
	d, e := catalog.New(catalog.Definition{Name: "inkwise", ID: "test", Version: "1", Resources: []catalog.Resource{{Name: "calendar", ID: "calendar", Kind: "reservations", KeyArity: 1}}})
	if e != nil {
		t.Fatal(e)
	}
	v, e := conflict.NewTemplate(p, d, conflict.Context{DatabaseIdentity: "123:456", Epoch: epoch, SchemaDigest: catalog.Digest("schema", nil)})
	if e != nil {
		t.Fatal(e)
	}
	x, e := v.Bind([]byte("{}"), "tenant", request)
	if e != nil {
		t.Fatal(e)
	}
	return &Prepared{bound: &postgres.Bound{}, action: x, charge: 16384, footprints: 1}
}
func TestBoundRelationsExhaustive(t *testing.T) {
	for start := 0; start < 4; start++ {
		for end := start + 1; end <= 4; end++ {
			for s2 := 0; s2 < 4; s2++ {
				for e2 := s2 + 1; e2 <= 4; e2++ {
					a, b := rangePrep(t, start, end, "a", 1), rangePrep(t, s2, e2, "b", 1)
					actual := dependency(&entry{p: a}, &entry{p: b})
					expected := start < e2 && s2 < end
					if actual != expected {
						t.Fatal(start, end, s2, e2, actual)
					}
				}
			}
		}
	}
	a := rangePrep(t, 0, 1, "same", 1)
	for _, b := range []*Prepared{rangePrep(t, 2, 3, "same", 1), rangePrep(t, 2, 3, "other", 2)} {
		if !dependency(&entry{p: a}, &entry{p: b}) {
			t.Fatal("identity or unknown context omitted")
		}
	}
	a, b := prep(t, "same", "a"), prep(t, "same", "b")
	if conflict.Classify(a.action, b.action).Class != conflict.Conditional || !dependency(&entry{p: a}, &entry{p: b}) {
		t.Fatal("conditional bypass")
	}
}
func TestDisjointIntervalsRunTogether(t *testing.T) {
	ctx := testctx(t)
	started := make(chan *postgres.Bound, 2)
	release := make(chan struct{})
	s, _ := newScheduler(config(), func(context.Context, *postgres.Bound, postgres.RetryPolicy) postgres.Result {
		started <- nil
		<-release
		return postgres.Result{Status: postgres.Committed}
	})
	a := submit(t, s, ctx, rangePrep(t, 0, 1, "a", 1))
	b := submit(t, s, ctx, rangePrep(t, 1, 2, "b", 1))
	recv(t, ctx, started)
	recv(t, ctx, started)
	if s.Snapshot().Active != 2 {
		t.Fatal("coarse serialization")
	}
	close(release)
	wait(t, ctx, a)
	wait(t, ctx, b)
	shutdown(t, s)
}
func TestPreclaimCancelRace(t *testing.T) {
	ctx := testctx(t)
	var calls atomic.Int64
	s, _ := newScheduler(config(), func(context.Context, *postgres.Bound, postgres.RetryPolicy) postgres.Result {
		calls.Add(1)
		return postgres.Result{Status: postgres.Committed}
	})
	for i := 0; i < 200; i++ {
		cc, cancel := context.WithCancel(ctx)
		h := submit(t, s, cc, prep(t, "a", fmt.Sprintf("r_%d", i)))
		cancel()
		o := wait(t, ctx, h)
		if o.Local != "returned" && o.Local != "canceled_before_start" {
			t.Fatal(o)
		}
	}
	shutdown(t, s)
	if calls.Load() > 200 {
		t.Fatal("duplicate invocation")
	}
}
