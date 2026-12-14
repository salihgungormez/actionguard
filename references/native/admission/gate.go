// Package admission implements bounded process-local Phase 4A baseline gates.
// A permit is an admission hint, never transaction ownership or proof of rollback.
package admission

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"sync"
	"time"

	"actionguard.dev/actionguard/conflict"
)

type Mode string

const (
	Direct       Mode = "direct"
	GlobalFIFO   Mode = "global_fifo"
	ResourceFIFO Mode = "resource_fifo"
	WorkerPool   Mode = "worker_pool"
)

var (
	ErrClosed       = errors.New("admission closed")
	ErrBackpressure = errors.New("admission capacity exhausted")
	ErrInvalid      = errors.New("invalid bound action or configuration")
)

type Config struct {
	Mode       Mode `json:"mode"`
	MaxRunning int  `json:"max_running"`
	MaxQueued  int  `json:"max_queued"`
}
type Stats struct {
	Running      int    `json:"running"`
	Queued       int    `json:"queued"`
	Admitted     uint64 `json:"admitted"`
	Canceled     uint64 `json:"canceled"`
	Backpressure uint64 `json:"backpressure"`
	Closed       bool   `json:"closed"`
}
type entry struct {
	seq                 uint64
	keys                []string
	authority           string
	state               string
	ready               chan struct{}
	arrived, dispatched time.Time
}
type Gate struct {
	mu         sync.Mutex
	config     Config
	stats      Stats
	next       uint64
	queue      []*entry
	active     map[uint64]*entry
	idle       chan struct{}
	idleClosed bool
}
type Permit struct {
	gate  *Gate
	entry *entry
	once  sync.Once
}

func New(c Config) (*Gate, error) {
	if c.MaxRunning < 1 || c.MaxRunning > 256 || c.MaxQueued < 0 || c.MaxQueued > 4096 {
		return nil, ErrInvalid
	}
	switch c.Mode {
	case Direct:
		if c.MaxQueued != 0 {
			return nil, ErrInvalid
		}
	case GlobalFIFO:
		if c.MaxRunning != 1 {
			return nil, ErrInvalid
		}
	case ResourceFIFO, WorkerPool:
	default:
		return nil, ErrInvalid
	}
	return &Gate{config: c, active: map[uint64]*entry{}, idle: make(chan struct{})}, nil
}
func (g *Gate) Explain() []byte { b, _ := json.Marshal(g.config); return b }
func (g *Gate) Snapshot() Stats {
	g.mu.Lock()
	defer g.mu.Unlock()
	s := g.stats
	s.Running = len(g.active)
	s.Queued = len(g.queue)
	return s
}

// summary uses only canonical opaque action data. Shared receipt identities and
// stable physical keys are retained; generations never partition physical keys.
func summary(a *conflict.Action) ([]string, string, error) {
	if a == nil || a.Hash() == "" {
		return nil, "", ErrInvalid
	}
	var d struct {
		Context    conflict.Context `json:"context"`
		Catalog    string           `json:"catalog"`
		Descriptor string           `json:"descriptor"`
		Tenant     string           `json:"tenant"`
		Request    string           `json:"request"`
	}
	if json.Unmarshal(a.Canonical(), &d) != nil || d.Catalog == "" || d.Request == "" {
		return nil, "", ErrInvalid
	}
	receipt, _ := json.Marshal([]string{d.Context.DatabaseIdentity, d.Catalog, d.Tenant, d.Request})
	authority, _ := json.Marshal([]any{d.Context, d.Catalog, d.Descriptor})
	set := map[string]bool{"receipt:" + string(receipt): true}
	for _, f := range a.Footprints() {
		set["resource:"+f.Key.Encode()] = true
	}
	keys := make([]string, 0, len(set))
	for k := range set {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys, string(authority), nil
}
func (g *Gate) Acquire(ctx context.Context, a *conflict.Action) (*Permit, error) {
	if g == nil || g.config.MaxRunning < 1 {
		return nil, ErrInvalid
	}
	keys, authority, err := summary(a)
	if err != nil {
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	g.mu.Lock()
	if g.stats.Closed {
		g.mu.Unlock()
		return nil, ErrClosed
	}
	e := &entry{keys: keys, authority: authority, state: "queued", ready: make(chan struct{}), arrived: time.Now()}
	g.next++
	e.seq = g.next
	if g.config.Mode == Direct {
		if len(g.active) >= g.config.MaxRunning {
			g.stats.Backpressure++
			g.mu.Unlock()
			return nil, ErrBackpressure
		}
		g.grant(e)
	} else {
		// Capacity includes a possible immediately dispatchable entry. Existing queued
		// requests cannot be evicted to admit a newcomer.
		if len(g.queue) >= g.config.MaxQueued && (len(g.queue) > 0 || len(g.active) >= g.config.MaxRunning) {
			g.stats.Backpressure++
			g.mu.Unlock()
			return nil, ErrBackpressure
		}
		g.queue = append(g.queue, e)
		g.dispatch()
		if e.state == "queued" && len(g.queue) > g.config.MaxQueued {
			g.remove(e)
			g.stats.Backpressure++
			g.mu.Unlock()
			return nil, ErrBackpressure
		}
	}
	g.mu.Unlock()
	select {
	case <-e.ready:
		g.mu.Lock()
		state := e.state
		g.mu.Unlock()
		if state == "closed" {
			return nil, ErrClosed
		}
		if err := ctx.Err(); err != nil {
			p := &Permit{gate: g, entry: e}
			p.Release()
			g.mu.Lock()
			g.stats.Canceled++
			g.mu.Unlock()
			return nil, err
		}
		return &Permit{gate: g, entry: e}, nil
	case <-ctx.Done():
		g.mu.Lock()
		if e.state == "queued" {
			g.remove(e)
		} else if e.state == "running" {
			delete(g.active, e.seq)
		}
		e.state = "canceled"
		g.stats.Canceled++
		g.dispatch()
		g.finishClose()
		g.mu.Unlock()
		return nil, ctx.Err()
	}
}
func (g *Gate) remove(e *entry) {
	for i, x := range g.queue {
		if x == e {
			g.queue = append(g.queue[:i], g.queue[i+1:]...)
			return
		}
	}
}
func (g *Gate) grant(e *entry) {
	e.state = "running"
	e.dispatched = time.Now()
	g.active[e.seq] = e
	g.stats.Admitted++
	close(e.ready)
}
func intersects(keys []string, set map[string]bool) bool {
	for _, k := range keys {
		if set[k] {
			return true
		}
	}
	return false
}

// A waiting request reserves its complete key set against younger conflicting
// requests. All keys are acquired together; there is no hold-and-wait.
func (g *Gate) dispatch() {
	used := map[string]bool{}
	authorities := map[string]bool{}
	for _, e := range g.active {
		for _, k := range e.keys {
			used[k] = true
		}
		authorities[e.authority] = true
	}
	blocked := map[string]bool{}
	earlier := map[string]bool{}
	kept := g.queue[:0]
	for _, e := range g.queue {
		eligible := len(g.active) < g.config.MaxRunning
		if g.config.Mode == ResourceFIFO {
			eligible = eligible && !intersects(e.keys, used) && !intersects(e.keys, blocked)
			for a := range authorities {
				if a != e.authority {
					eligible = false
				}
			}
			for a := range earlier {
				if a != e.authority {
					eligible = false
				}
			}
		}
		if eligible {
			g.grant(e)
			for _, k := range e.keys {
				used[k] = true
			}
			authorities[e.authority] = true
		} else {
			kept = append(kept, e)
			for _, k := range e.keys {
				blocked[k] = true
			}
			earlier[e.authority] = true
		}
	}
	g.queue = kept
}
func (p *Permit) Sequence() uint64         { return p.entry.seq }
func (p *Permit) QueueWait() time.Duration { return p.entry.dispatched.Sub(p.entry.arrived) }

// Release must run only after the sealed Execute call returns, even on cancellation
// or uncertainty. It does not assert a database rollback or replay an operation.
func (p *Permit) Release() {
	if p == nil || p.gate == nil || p.entry == nil {
		return
	}
	p.once.Do(func() {
		g := p.gate
		g.mu.Lock()
		defer g.mu.Unlock()
		delete(g.active, p.entry.seq)
		p.entry.state = "completed"
		g.dispatch()
		g.finishClose()
	})
}
func (g *Gate) Close() {
	if g == nil || g.idle == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.stats.Closed {
		return
	}
	g.stats.Closed = true
	for _, e := range g.queue {
		e.state = "closed"
		close(e.ready)
	}
	g.queue = nil
	g.finishClose()
}
func (g *Gate) finishClose() {
	if g.stats.Closed && len(g.active) == 0 && !g.idleClosed {
		close(g.idle)
		g.idleClosed = true
	}
}
func (g *Gate) Shutdown(ctx context.Context) error {
	if g == nil || g.idle == nil {
		return ErrInvalid
	}
	g.Close()
	select {
	case <-g.idle:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
