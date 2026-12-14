package admission

import (
	"actionguard.dev/actionguard/catalog"
	"actionguard.dev/actionguard/compiler"
	"actionguard.dev/actionguard/conflict"
	"actionguard.dev/actionguard/contract"
	"actionguard.dev/actionguard/expr"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"runtime"
	"sync"
	"testing"
	"testing/quick"
	"time"
)

func template(t testing.TB, multi bool) *conflict.Template {
	t.Helper()
	raw, e := os.ReadFile("../examples/valid/counter.json")
	if e != nil {
		t.Fatal(e)
	}
	if multi {
		var s contract.Source
		if e = json.Unmarshal(raw, &s); e != nil {
			t.Fatal(e)
		}
		op := s.Operations[0]
		key := "shared"
		op.Keys = []expr.Source{{Op: "literal", Type: expr.ID, Value: &key}}
		s.Operations = append(s.Operations, op)
		raw, _ = json.Marshal(s)
	}
	p, d := compiler.Compile(raw)
	if len(d) > 0 {
		t.Fatal(d)
	}
	catalogue, e := catalog.New(catalog.Definition{Name: "inkwise", ID: "test", Version: "1", Resources: []catalog.Resource{{Name: "credits", ID: "credits", Kind: "counter", KeyArity: 1, Max: "1000000"}}})
	if e != nil {
		t.Fatal(e)
	}
	v, e := conflict.NewTemplate(p, catalogue, conflict.Context{DatabaseIdentity: "123:456", Epoch: 1, SchemaDigest: catalog.Digest("schema", nil)})
	if e != nil {
		t.Fatal(e)
	}
	return v
}
func action(t testing.TB, v *conflict.Template, key, id string) *conflict.Action {
	t.Helper()
	raw, _ := json.Marshal(map[string]string{"account": key, "amount": "1"})
	a, e := v.Bind(raw, "tenant", id)
	if e != nil {
		t.Fatal(e)
	}
	return a
}
func wait(t *testing.T, g *Gate, n int) {
	t.Helper()
	until := time.Now().Add(3 * time.Second)
	for g.Snapshot().Queued != n {
		if time.Now().After(until) {
			t.Fatal("queue barrier", g.Snapshot(), n)
		}
		runtime.Gosched()
	}
}
func TestResourceFIFOAndCancellation(t *testing.T) {
	v := template(t, false)
	g, _ := New(Config{ResourceFIFO, 2, 8})
	defer g.Close()
	p, e := g.Acquire(context.Background(), action(t, v, "a", "one"))
	if e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		permit, e := g.Acquire(ctx, action(t, v, "a", "two"))
		if permit != nil {
			permit.Release()
		}
		done <- e
	}()
	wait(t, g, 1)
	independent, e := g.Acquire(context.Background(), action(t, v, "b", "three"))
	if e != nil {
		t.Fatal(e)
	}
	independent.Release()
	cancel()
	if !errors.Is(<-done, context.Canceled) {
		t.Fatal("queued cancellation")
	}
	p.Release()
	p.Release()
	if e = g.Shutdown(context.Background()); e != nil {
		t.Fatal(e)
	}
	if g.Snapshot().Running != 0 || g.Snapshot().Queued != 0 {
		t.Fatal(g.Snapshot())
	}
}
func TestMultiResourceNoBypass(t *testing.T) {
	v := template(t, true)
	g, _ := New(Config{ResourceFIFO, 3, 8})
	first, _ := g.Acquire(context.Background(), action(t, v, "a", "first"))
	done := make(chan *Permit, 2)
	go func() {
		p, e := g.Acquire(context.Background(), action(t, v, "b", "second"))
		if e != nil {
			t.Error(e)
		}
		done <- p
	}()
	wait(t, g, 1)
	go func() {
		p, e := g.Acquire(context.Background(), action(t, v, "c", "third"))
		if e != nil {
			t.Error(e)
		}
		done <- p
	}()
	wait(t, g, 2)
	first.Release()
	second := <-done
	if second == nil || second.Sequence() != 2 {
		t.Fatal("older conflicting request bypassed")
	}
	second.Release()
	third := <-done
	if third == nil || third.Sequence() != 3 {
		t.Fatal("third dispatch")
	}
	third.Release()
	g.Shutdown(context.Background())
}
func TestCloseBackpressureAndDispatchRace(t *testing.T) {
	v := template(t, false)
	for i := 0; i < 100; i++ {
		g, _ := New(Config{GlobalFIFO, 1, 1})
		a := action(t, v, "a", "one")
		p, _ := g.Acquire(context.Background(), a)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			p, e := g.Acquire(ctx, a)
			if p != nil {
				p.Release()
			}
			done <- e
		}()
		wait(t, g, 1)
		if _, e := g.Acquire(context.Background(), a); !errors.Is(e, ErrBackpressure) {
			t.Fatal("unbounded queue")
		}
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); cancel() }()
		go func() { defer wg.Done(); p.Release() }()
		wg.Wait()
		<-done
		if e := g.Shutdown(context.Background()); e != nil {
			t.Fatal(e)
		}
		if g.Snapshot().Running != 0 {
			t.Fatal("permit leak")
		}
	}
	g, _ := New(Config{GlobalFIFO, 1, 2})
	a := action(t, v, "a", "one")
	p, _ := g.Acquire(context.Background(), a)
	done := make(chan error, 1)
	go func() { _, e := g.Acquire(context.Background(), a); done <- e }()
	wait(t, g, 1)
	g.Close()
	if !errors.Is(<-done, ErrClosed) {
		t.Fatal("close dropped waiting result")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if !errors.Is(g.Shutdown(ctx), context.Canceled) {
		t.Fatal("shutdown reported completed running task")
	}
	p.Release()
	if e := g.Shutdown(context.Background()); e != nil {
		t.Fatal(e)
	}
}
func TestPropertiesAndNegativeControls(t *testing.T) {
	v := template(t, false)
	property := func(a, b uint8) bool {
		left := action(t, v, fmt.Sprint(a%4), "left")
		right := action(t, v, fmt.Sprint(b%4), "right")
		x, _, _ := summary(left)
		y, _, _ := summary(right)
		set := map[string]bool{}
		for _, k := range x {
			set[k] = true
		}
		overlap := intersects(y, set)
		if !overlap && conflict.Classify(left, right).Class != conflict.Independent {
			return false
		}
		return true
	}
	if e := quick.Check(property, &quick.Config{MaxCount: 1000, Rand: rand.New(rand.NewSource(417738))}); e != nil {
		t.Fatal(e)
	}
	// Broken key-only control must fail to distinguish duplicate receipt identities.
	a, b := action(t, v, "a", "duplicate"), action(t, v, "b", "duplicate")
	x, _, _ := summary(a)
	y, _, _ := summary(b)
	if x[0] != y[0] || conflict.Classify(a, b).Class != conflict.Coordination {
		t.Fatal("missing-receipt negative control not detectable")
	}
	if _, e := (&Gate{}).Acquire(context.Background(), a); e == nil {
		t.Fatal("zero gate")
	}
	(&Permit{}).Release()
	for _, c := range []Config{{"bad", 1, 1}, {GlobalFIFO, 2, 1}, {Direct, 1, 1}, {ResourceFIFO, 257, 1}} {
		if _, e := New(c); e == nil {
			t.Fatal("invalid config")
		}
	}
}
func FuzzGateLifecycle(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4})
	f.Fuzz(func(t *testing.T, data []byte) {
		v := template(t, false)
		g, _ := New(Config{Direct, 4, 0})
		permits := []*Permit{}
		if len(data) > 128 {
			data = data[:128]
		}
		for i, b := range data {
			if b%3 == 0 && len(permits) > 0 {
				permits[0].Release()
				permits = permits[1:]
			} else {
				p, e := g.Acquire(context.Background(), action(t, v, fmt.Sprint(b%4), fmt.Sprint("r", i)))
				if e == nil {
					permits = append(permits, p)
				} else if !errors.Is(e, ErrBackpressure) {
					t.Fatal(e)
				}
			}
		}
		g.Close()
		for _, p := range permits {
			p.Release()
		}
		if e := g.Shutdown(context.Background()); e != nil {
			t.Fatal(e)
		}
	})
}
