//go:build indexedreview

package scheduler

import (
	"actionguard.dev/actionguard/conflict"
	"actionguard.dev/actionguard/postgres"
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
)

// ReviewHarness is a tagged, synchronous test adapter. Submit/dispatch/cancel/
// invoke/close are real methods. Claim is an explicit worker-claim abstraction;
// actual worker/monitor goroutines are covered by the untagged regression tests.
type ReviewHarness struct {
	s       *Scheduler
	handles map[uint64]*Handle
	entries map[uint64]*entry
}
type ReviewState struct {
	Queue, Active                      []uint64
	States                             []string
	Outcomes                           []string
	Canceled                           []uint64
	Charges                            int64
	Footprints                         int
	Completed, Accepted, Backpressured uint64
	Closed, Unresolved                 bool
}

func NewReviewHarness(workers, queued int) *ReviewHarness {
	s := &Scheduler{cfg: Config{Workers: workers, MaxQueued: queued, MaxChargedBytes: 128 * 1024 * 1024, MaxFootprints: 65536, Protocol: V1}, wake: make(chan struct{}, 1), monitorStop: make(chan struct{})}
	s.cond = sync.NewCond(&s.mu)
	return &ReviewHarness{s: s, handles: map[uint64]*Handle{}, entries: map[uint64]*entry{}}
}
func (h *ReviewHarness) Add(a *conflict.Action) string {
	p := &Prepared{action: a, bound: &postgres.Bound{}, charge: 16384, footprints: len(a.Footprints())}
	handle, err := h.s.Submit(context.Background(), p)
	if err != nil {
		return err.Error()
	}
	h.handles[handle.seq] = handle
	h.entries[handle.seq] = handle.e
	return fmt.Sprint(handle.seq)
}
func (h *ReviewHarness) Event(kind string, id uint64) {
	s := h.s
	e := h.entries[id]
	if kind == "close" {
		s.Close()
		return
	}
	if kind == "scan" {
		s.mu.Lock()
		s.dispatchLocked()
		s.mu.Unlock()
		return
	}
	if e == nil || e.state == "finished" {
		return
	}
	switch kind {
	case "context":
		e.cancel()
	case "cancel":
		h.handles[id].Cancel()
	case "claim":
		s.mu.Lock()
		if e.state == "dispatched" {
			if e.ctx.Err() != nil {
				s.cancelLocked(e)
				s.dispatchLocked()
			} else {
				e.state = "executing"
			}
		}
		s.mu.Unlock()
	case "return", "unknown", "fail":
		if e.state != "executing" {
			return
		}
		s.execute = func(context.Context, *postgres.Bound, postgres.RetryPolicy) postgres.Result {
			if kind == "fail" {
				panic("owned review failure")
			}
			if kind == "unknown" {
				return postgres.Result{Status: postgres.Unknown}
			}
			return postgres.Result{Status: postgres.Committed}
		}
		s.invoke(e)
	}
}
func (h *ReviewHarness) State() ReviewState {
	s := h.s
	s.mu.Lock()
	defer s.mu.Unlock()
	x := ReviewState{Queue: []uint64{}, Active: []uint64{}, States: []string{}, Charges: s.bytes, Footprints: s.footprints, Completed: s.completed, Accepted: s.accepted, Backpressured: s.backpressured, Closed: s.closed, Unresolved: s.unresolved}
	for _, e := range s.queue {
		x.Queue = append(x.Queue, e.seq)
	}
	for _, e := range s.active {
		x.Active = append(x.Active, e.seq)
	}
	for id, handle := range h.handles {
		select {
		case <-handle.done:
			native := ""
			if handle.outcome.Result != nil {
				raw, _ := json.Marshal(handle.outcome.Result)
				native = string(raw)
			}
			x.Outcomes = append(x.Outcomes, fmt.Sprint(id)+":"+handle.outcome.Local+":"+native)
		default:
		}
	}
	sort.Strings(x.Outcomes)
	for i := uint64(1); i <= s.next; i++ {
		if e := h.entries[i]; e != nil {
			if e.ctx != nil && e.ctx.Err() != nil {
				x.Canceled = append(x.Canceled, i)
			}
			x.States = append(x.States, fmt.Sprint(i)+":"+e.state)
		} else {
			x.States = append(x.States, fmt.Sprint(i)+":finished")
		}
	}
	return x
}
