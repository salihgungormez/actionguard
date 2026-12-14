package adaptive

import (
	"actionguard.dev/actionguard/catalog"
	"actionguard.dev/actionguard/compiler"
	"actionguard.dev/actionguard/conflict"
	"actionguard.dev/actionguard/postgres"
	"context"
	"encoding/json"
	"math"
	"math/rand"
	"runtime"
	"sync"
	"testing"
	"time"
)

func testConfig() Config {
	return Config{Mode: Adaptive, Policy: Pairwise, Workers: 2, BatchSize: 8, MaxOutstanding: 32, MaxFootprints: 128, MaxChargedBytes: 32 * 1024 * 1024, Admission: postgres.AdmissionV2, Locking: postgres.PrelockV1Locking, Retry: postgres.RetryPolicy{MaxAttempts: 20, Backoff: time.Millisecond}}
}
func prepared(t testing.TB) *Prepared { return preparedKey(t, "a") }
func preparedKey(t testing.TB, key string) *Prepared {
	t.Helper()
	src := []byte(`{"language":"actionguard/v1","name":"counter","version":"1","catalog":"inkwise","catalog_version":"1","parameters":[{"name":"account","type":"id"},{"name":"amount","type":"int64"}],"resources":[{"name":"credits","kind":"counter","key_arity":1}],"invariants":[{"kind":"bounded_counter","resource":"credits","max":"1000000"}],"operations":[{"kind":"add_counter","resource":"credits","keys":[{"op":"param","name":"account"}],"delta":{"op":"param","name":"amount"}}]}`)
	p, di := compiler.Compile(src)
	if len(di) > 0 {
		t.Fatal(di)
	}
	d, e := catalog.New(catalog.Definition{Name: "inkwise", ID: "inkwise", Version: "1", Resources: []catalog.Resource{{Name: "credits", ID: "credits", Kind: "counter", KeyArity: 1, Max: "1000000"}}})
	if e != nil {
		t.Fatal(e)
	}
	raw, _ := json.Marshal(map[string]string{"account": key, "amount": "1"})
	tmpl, e := conflict.NewTemplate(p, d, conflict.Context{DatabaseIdentity: "db", Epoch: 1, SchemaDigest: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"})
	if e != nil {
		t.Fatal(e)
	}
	a, e := tmpl.Bind(raw, "tenant", key)
	if e != nil {
		t.Fatal(e)
	}
	return &Prepared{bound: &postgres.Bound{}, action: a, charge: 32768, footprints: 1}
}

type fakeBackend struct {
	mu            sync.Mutex
	out           []chan Outcome
	closed        bool
	shutdownBlock <-chan struct{}
	shutdownErr   error
}

func (b *fakeBackend) submit(r *request) (<-chan Outcome, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	ch := make(chan Outcome, 1)
	b.out = append(b.out, ch)
	return ch, nil
}
func (b *fakeBackend) close() { b.mu.Lock(); b.closed = true; b.mu.Unlock() }
func (b *fakeBackend) shutdown(ctx context.Context) error {
	b.close()
	if b.shutdownBlock != nil {
		select {
		case <-b.shutdownBlock:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return b.shutdownErr
}
func (b *fakeBackend) complete(o Outcome) {
	b.mu.Lock()
	out := append([]chan Outcome{}, b.out...)
	b.out = nil
	b.mu.Unlock()
	for _, ch := range out {
		ch <- o
		close(ch)
	}
}
func waitFor(t testing.TB, condition func() bool) {
	t.Helper()
	deadline := time.After(3 * time.Second)
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for !condition() {
		select {
		case <-deadline:
			t.Fatal("condition not reached")
		case <-tick.C:
		}
	}
}
func TestEpochDrainAndQueuedCancellation(t *testing.T) {
	var mu sync.Mutex
	bs := []*fakeBackend{}
	e, err := newEngine(testConfig(), func(p Policy) (backend, error) {
		b := &fakeBackend{}
		mu.Lock()
		bs = append(bs, b)
		mu.Unlock()
		return b, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	p := prepared(t)
	h, err := e.Submit(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return e.Snapshot().EpochRemaining == 1 })
	ctx, cancel := context.WithCancel(context.Background())
	q, err := e.Submit(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	out, err := q.Wait(context.Background())
	if err != nil || out.Local != "canceled_before_start" {
		t.Fatal(out, err)
	}
	mu.Lock()
	b := bs[0]
	count := len(bs)
	mu.Unlock()
	if count != 1 {
		t.Fatal("new backend while active")
	}
	b.complete(Outcome{Local: "returned", Result: &postgres.Result{Status: postgres.Committed}})
	if _, err = h.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx2, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	if err = e.Shutdown(ctx2); err != nil {
		t.Fatal(err)
	}
	if e.Snapshot().Outstanding != 0 {
		t.Fatal(e.Snapshot())
	}
}
func TestUnknownQuarantineNoReplacement(t *testing.T) {
	created := 0
	b := &fakeBackend{}
	e, _ := newEngine(testConfig(), func(Policy) (backend, error) { created++; return b, nil })
	h, _ := e.Submit(context.Background(), prepared(t))
	waitFor(t, func() bool { return e.Snapshot().EpochRemaining == 1 })
	b.complete(Outcome{Local: "returned", Result: &postgres.Result{Status: postgres.Unknown}})
	o, _ := h.Wait(context.Background())
	if o.Result.Status != postgres.Unknown {
		t.Fatal(o)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if e.Shutdown(ctx) != ErrUnresolved {
		t.Fatal("unknown barrier not sticky")
	}
	if created != 1 || e.Snapshot().Quarantined != 1 || e.Snapshot().Outstanding != 1 {
		t.Fatal(created, e.Snapshot())
	}
	if _, err := e.Submit(context.Background(), prepared(t)); err != ErrClosed {
		t.Fatal(err)
	}
}
func TestCanceledBeforeStartIsNotUnavailable(t *testing.T) {
	b := &fakeBackend{}
	e, _ := newEngine(testConfig(), func(Policy) (backend, error) { return b, nil })
	h, _ := e.Submit(context.Background(), prepared(t))
	waitFor(t, func() bool { return e.Snapshot().EpochRemaining == 1 })
	b.complete(Outcome{Local: "canceled_before_start"})
	if _, err := h.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := e.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}
func TestShutdownTimeoutNeverReplaces(t *testing.T) {
	block := make(chan struct{})
	b := &fakeBackend{shutdownBlock: block}
	count := 0
	e, _ := newEngine(testConfig(), func(Policy) (backend, error) { count++; return b, nil })
	h, _ := e.Submit(context.Background(), prepared(t))
	waitFor(t, func() bool { return e.Snapshot().EpochRemaining == 1 })
	b.complete(Outcome{Local: "returned", Result: &postgres.Result{Status: postgres.Committed}})
	h.Wait(context.Background())
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if e.Shutdown(ctx) != context.DeadlineExceeded {
		t.Fatal("shutdown unexpectedly complete")
	}
	if count != 1 {
		t.Fatal("replacement while shutdown unresolved")
	}
	close(block)
	ctx2, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	if err := e.Shutdown(ctx2); err != nil {
		t.Fatal(err)
	}
}
func TestControllerDeterminismAndDwell(t *testing.T) {
	rng := rand.New(rand.NewSource(20261212))
	a, b := controller{current: Pairwise}, controller{current: Pairwise}
	last := -100
	for epoch := 1; epoch <= 1000; epoch++ {
		m := Metrics{Queued: rng.Intn(32), PriorCalls: 8, PriorExtraAttempts: rng.Intn(16)}
		x, y := a.choose(Adaptive, Pairwise, m, uint64(epoch)), b.choose(Adaptive, Pairwise, m, uint64(epoch))
		if x != y {
			t.Fatal("nondeterministic")
		}
		if x.Selected != x.Previous {
			if epoch-last < 2 {
				t.Fatal("oscillation")
			}
			last = epoch
		}
		a.completed++
		b.completed++
	}
}
func FuzzController(f *testing.F) {
	f.Add([]byte{1, 2, 8, 16, 1, 16})
	f.Fuzz(func(t *testing.T, raw []byte) {
		if len(raw) > 2048 {
			return
		}
		c := controller{current: Pairwise}
		for i, x := range raw {
			d := c.choose(Adaptive, Pairwise, Metrics{Queued: int(x % 64)}, uint64(i+1))
			if !validPolicy(d.Selected) {
				t.Fatal(d)
			}
			c.completed++
		}
	})
}

func TestHysteresisStreakBounded(t *testing.T) {
	c := controller{current: Pairwise}
	for i := 0; i < 10000; i++ {
		c.choose(Adaptive, Pairwise, Metrics{Queued: 4}, uint64(i+1))
		c.completed++
	}
	if c.streak > 2 {
		t.Fatal("unbounded hysteresis state", c.streak)
	}
}
func TestBackpressureAndCancellationDrain(t *testing.T) {
	b := &fakeBackend{}
	c := testConfig()
	c.MaxOutstanding = 8
	c.BatchSize = 8
	e, _ := newEngine(c, func(Policy) (backend, error) { return b, nil })
	p := prepared(t)
	handles := []*Handle{}
	for i := 0; i < 8; i++ {
		h, err := e.Submit(context.Background(), p)
		if err != nil {
			t.Fatal(err)
		}
		handles = append(handles, h)
	}
	if _, err := e.Submit(context.Background(), p); err != ErrBackpressure {
		t.Fatal(err)
	}
	e.Close()
	for _, h := range handles {
		h.Cancel()
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		b.complete(Outcome{Local: "canceled_before_start"})
		if e.Snapshot().EpochRemaining == 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := e.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}
func TestSequenceOverflowFailsClosed(t *testing.T) {
	e, _ := newEngine(testConfig(), func(Policy) (backend, error) { t.Error("factory should not start"); return &fakeBackend{}, nil })
	e.mu.Lock()
	e.next = math.MaxUint64
	e.mu.Unlock()
	if _, err := e.Submit(context.Background(), prepared(t)); err != ErrBackpressure {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := e.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}
func TestSerialNonreturnQuarantinesAndDrains(t *testing.T) {
	for _, mode := range []string{"panic", "goexit", "unknown"} {
		t.Run(mode, func(t *testing.T) {
			calls := 0
			b := &serialBackend{cfg: testConfig(), queue: make(chan serialJob, 2), done: make(chan struct{})}
			b.execute = func(context.Context, *postgres.Bound, postgres.RetryPolicy) postgres.Result {
				calls++
				switch mode {
				case "goexit":
					runtime.Goexit()
				case "panic":
					panic("owned test fault")
				}
				return postgres.Result{Status: postgres.Unknown}
			}
			r := &request{ctx: context.Background(), p: &Prepared{}}
			one, _ := b.submit(r)
			two, _ := b.submit(r)
			go b.run()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			for _, ch := range []<-chan Outcome{one, two} {
				select {
				case o := <-ch:
					if o.Local == "" {
						t.Fatal("missing outcome")
					}
				case <-ctx.Done():
					t.Fatal("lost handle")
				}
			}
			if err := b.shutdown(ctx); err != ErrUnresolved {
				t.Fatal(err)
			}
			if calls != 1 {
				t.Fatal("replayed/bypassed unresolved", calls)
			}
		})
	}
}

func BenchmarkPolicyRecommendation(b *testing.B) {
	m := Metrics{Queued: 32, SamplePairs: 8, SampleConflicts: 0, Footprints: 32}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = recommend(m)
	}
}
func BenchmarkQuiescentDecision(b *testing.B) {
	c := controller{current: Pairwise}
	m := Metrics{Queued: 32}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = c.choose(Adaptive, Pairwise, m, uint64(i+1))
		c.completed++
	}
}
func TestThreeEpochHysteresisSwitchOnlyAfterDrain(t *testing.T) {
	var mu sync.Mutex
	bs := []*fakeBackend{}
	policies := []Policy{}
	e, err := newEngine(testConfig(), func(p Policy) (backend, error) {
		b := &fakeBackend{}
		mu.Lock()
		bs = append(bs, b)
		policies = append(policies, p)
		mu.Unlock()
		return b, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	first, _ := e.Submit(context.Background(), preparedKey(t, "first"))
	waitFor(t, func() bool { return e.Snapshot().EpochRemaining == 1 })
	hs := []*Handle{first}
	for i := 0; i < 16; i++ {
		h, err := e.Submit(context.Background(), preparedKey(t, string(rune('a'+i))))
		if err != nil {
			t.Fatal(err)
		}
		hs = append(hs, h)
	}
	for epoch := uint64(1); epoch <= 3; epoch++ {
		waitFor(t, func() bool { s := e.Snapshot(); return s.Epoch == epoch && s.EpochRemaining > 0 })
		mu.Lock()
		if len(bs) != int(epoch) {
			t.Fatal("overlapping epoch construction")
		}
		b := bs[epoch-1]
		selected := policies[epoch-1]
		mu.Unlock()
		if epoch == 3 && selected != Indexed {
			t.Fatal("hysteresis never switched", policies)
		}
		b.complete(Outcome{Local: "returned", Result: &postgres.Result{Status: postgres.Committed}})
	}
	for _, h := range hs {
		if _, err := h.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := e.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	s := e.Snapshot()
	if s.Outstanding != 0 || s.Quarantined != 0 || s.CompletedEpochs != 3 {
		t.Fatal(s)
	}
}
