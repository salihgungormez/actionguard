package adaptive

import (
	"actionguard.dev/actionguard/postgres"
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

// A finite current cohort cannot be extended by later accepted arrivals. Check
// five successive cohorts while new work arrives behind older pending work.
func TestContinuousArrivalCohorts(t *testing.T) {
	// Capture sequences by wrapping the private backend submit boundary.
	created := make(chan *sequenceBackend, 8)
	c := testConfig()
	c.BatchSize = 2
	c.MaxOutstanding = 8
	e, err := newEngine(c, func(Policy) (backend, error) {
		b := &sequenceBackend{fakeBackend: &fakeBackend{}}
		created <- b
		return b, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	handles := []*Handle{}
	submit := func() {
		h, err := e.Submit(context.Background(), preparedKey(t, fmt.Sprint("arrival_", len(handles))))
		if err != nil {
			t.Fatal(err)
		}
		handles = append(handles, h)
	}
	submit()
	first := <-created
	waitFor(t, func() bool { return e.Snapshot().EpochRemaining == 1 })
	submit()
	submit()
	next := uint64(1)
	for epoch := 0; epoch < 5; epoch++ {
		b := first
		if epoch > 0 {
			select {
			case b = <-created:
			case <-time.After(3 * time.Second):
				t.Fatal("cohort did not progress")
			}
		}
		n := 2
		if epoch == 0 {
			n = 1
		}
		waitFor(t, func() bool { b.mu.Lock(); defer b.mu.Unlock(); return len(b.sequences) == n })
		b.mu.Lock()
		seq := append([]uint64(nil), b.sequences...)
		b.mu.Unlock()
		for _, s := range seq {
			if s != next {
				t.Fatal("newer arrival bypassed older pending", seq, next)
			}
			next++
		}
		if epoch < 3 {
			submit()
			submit()
		}
		b.complete(Outcome{Local: "returned", Result: &postgres.Result{Status: postgres.Committed}})
	}
	for _, h := range handles {
		if _, err := h.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := e.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if next != 10 || e.Snapshot().Outstanding != 0 {
		t.Fatal("cohort accounting", next, e.Snapshot())
	}
}

type sequenceBackend struct {
	*fakeBackend
	mu        sync.Mutex
	sequences []uint64
}

func (b *sequenceBackend) submit(r *request) (<-chan Outcome, error) {
	ch, err := b.fakeBackend.submit(r)
	if err == nil {
		b.mu.Lock()
		b.sequences = append(b.sequences, r.seq)
		b.mu.Unlock()
	}
	return ch, err
}
