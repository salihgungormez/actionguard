//go:build postgres

package phase4

import (
	"actionguard.dev/actionguard/admission"
	"actionguard.dev/actionguard/conflict"
	"actionguard.dev/actionguard/postgres"
	"context"
	"errors"
	"runtime"
	"testing"
	"time"
)

func TestPhase4QueuedCancellation(t *testing.T) {
	h := newHarness(t, "1000000")
	plan := h.plan("cancel", add())
	h.seed("hot", 10)
	view, e := conflict.FromPlan(plan, h.programs[plan.Hash()])
	if e != nil {
		t.Fatal(e)
	}
	raw := input("hot", "-1", "2026-12-09T12:00:00Z", "2026-12-09T13:00:00Z", "")
	a, e := view.Bind(raw, "tenant", "queued")
	if e != nil {
		t.Fatal(e)
	}
	b, e := plan.Bind(raw, "tenant", "queued")
	if e != nil {
		t.Fatal(e)
	}
	g, _ := admission.New(admission.Config{Mode: admission.GlobalFIFO, MaxRunning: 1, MaxQueued: 2})
	first, e := g.Acquire(h.ctx, a)
	if e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithCancel(h.ctx)
	done := make(chan error, 1)
	go func() {
		p, e := g.Acquire(ctx, a)
		if p != nil {
			p.Release()
		}
		done <- e
	}()
	deadline := time.Now().Add(3 * time.Second)
	for g.Snapshot().Queued != 1 {
		if time.Now().After(deadline) {
			t.Fatal("queue barrier")
		}
		runtime.Gosched()
	}
	cancel()
	if !errors.Is(<-done, context.Canceled) {
		t.Fatal("queued result")
	}
	first.Release()
	_, receipts, e := independentSnapshot(h, map[string]int64{"credits": 1000000})
	if e != nil || len(receipts) != 0 {
		t.Fatal("queued canceled operation reached durable admission", e, receipts)
	}
	permit, e := g.Acquire(h.ctx, a)
	if e != nil {
		t.Fatal(e)
	}
	canceled, stop := context.WithCancel(h.ctx)
	stop()
	result := h.runtime.Execute(canceled, b, RetryPolicy{MaxAttempts: 20, Backoff: time.Millisecond})
	permit.Release()
	if result.Status != postgres.Canceled {
		t.Fatal("post-dispatch cancellation classification", result)
	}
	if e = g.Shutdown(h.ctx); e != nil {
		t.Fatal(e)
	}
	h.oracle()
	assertHygiene(t, h)
}
