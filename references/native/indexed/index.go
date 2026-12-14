package indexed

import (
	"actionguard.dev/actionguard/conflict"
	"encoding/json"
)

// IndexStats are cumulative local diagnostic counters, not timing or RSS bounds.
// All updates and snapshots use the coordinator mutex. No action data is retained.
type IndexStats struct {
	Passes, Builds, Records, Queries, PostingVisits, OwnerVisits, ClassifierCalls, Fallbacks uint64
}

func (s *Scheduler) IndexStats() IndexStats { s.mu.Lock(); defer s.mu.Unlock(); return s.indexStats }

type authority struct {
	Context             conflict.Context
	Catalog, Descriptor string
}
type receiptKey struct{ Database, Catalog, Tenant, Request string }
type summary struct {
	auth       authority
	receipt    receiptKey
	footprints []conflict.Footprint
}
type posting struct {
	owner  *entry
	access string
	span   *conflict.Span
}
type scopeIndex struct {
	built          bool
	auth           authority
	hasAuth, mixed bool
	resources      map[conflict.PhysicalKey][]posting
	receipts       map[receiptKey][]*entry
}
type scanPass struct {
	s                    *Scheduler
	disabled             bool
	records, bytes, work int
	cache                map[*entry]*summary
	a, b                 scopeIndex
}

func newPass(s *Scheduler) *scanPass {
	s.indexStats.Passes++
	return &scanPass{s: s, disabled: s.cfg.Strategy != Indexed}
}
func (p *scanPass) fail() { p.disabled = true }
func (p *scanPass) summary(e *entry) *summary {
	if v := p.cache[e]; v != nil {
		return v
	}
	if p.disabled || e == nil || e.p == nil || e.p.action == nil {
		p.fail()
		return nil
	}
	// The action is opaque and immutable. Decode only its canonical metadata, never
	// developer-supplied summaries. Footprints come from the unchanged accessor.
	raw := e.p.action.Canonical()
	if len(raw) > 256*1024 || len(raw) > p.s.cfg.IndexBudget.KeyBytes-p.bytes {
		p.fail()
		return nil
	}
	var d struct {
		Version    string           `json:"version"`
		Context    conflict.Context `json:"context"`
		Catalog    string           `json:"catalog"`
		Descriptor string           `json:"descriptor"`
		Tenant     string           `json:"tenant"`
		Request    string           `json:"request"`
	}
	if json.Unmarshal(raw, &d) != nil || d.Version != conflict.Version || e.p.action.Hash() == "" {
		p.fail()
		return nil
	}
	fs := e.p.action.Footprints()
	n := len(fs) + 1
	if n > p.s.cfg.IndexBudget.Records-p.records {
		p.fail()
		return nil
	}
	for _, f := range fs {
		if (f.Access != "read" && f.Access != "read_write") || (f.Predicate != "point" && f.Predicate != "overlap") || (f.Kind != "add_counter" && f.Kind != "reserve_interval") {
			p.fail()
			return nil
		}
		if f.Range != nil && conflict.RangeRelation(f.Range, f.Range) == conflict.RangeUnknown {
			p.fail()
			return nil
		}
	}
	v := &summary{authority{d.Context, d.Catalog, d.Descriptor}, receiptKey{d.Context.DatabaseIdentity, d.Catalog, d.Tenant, d.Request}, fs}
	p.records += n
	p.bytes += len(raw)
	if p.cache == nil {
		p.cache = make(map[*entry]*summary)
	}
	p.cache[e] = v
	return v
}
func (p *scanPass) scope(active bool) *scopeIndex {
	if active {
		return &p.a
	}
	return &p.b
}
func (p *scanPass) add(ix *scopeIndex, e *entry) {
	if p.disabled {
		return
	}
	v := p.summary(e)
	if v == nil {
		return
	}
	// Preflight all records before publishing any posting. A failed append disables
	// the entire pass; subsequent queries use current authoritative full scopes.
	n := len(v.footprints) + 1
	if n > p.s.cfg.IndexBudget.Records-p.records {
		p.fail()
		return
	}
	p.records += n
	if !ix.hasAuth {
		ix.auth = v.auth
		ix.hasAuth = true
	} else if ix.auth != v.auth {
		ix.mixed = true
	}
	ix.receipts[v.receipt] = append(ix.receipts[v.receipt], e)
	for _, f := range v.footprints {
		ix.resources[f.Key] = append(ix.resources[f.Key], posting{e, f.Access, f.Range})
	}
	p.s.indexStats.Records += uint64(n)
	if p.s.auditIndex != nil {
		p.s.auditIndex("append", p, ix, e)
	}
}
func (p *scanPass) append(e *entry, active bool) {
	if len(p.s.active) >= p.s.cfg.Workers {
		p.fail()
		return
	}
	ix := p.scope(active)
	if ix.built && !p.disabled {
		p.add(ix, e)
	}
}
func (p *scanPass) build(ix *scopeIndex, scope []*entry) {
	p.s.indexStats.Builds++
	ix.resources = make(map[conflict.PhysicalKey][]posting)
	ix.receipts = make(map[receiptKey][]*entry)
	for _, e := range scope {
		p.add(ix, e)
		if p.disabled {
			return
		}
	}
	ix.built = true
	if p.s.auditIndex != nil {
		p.s.auditIndex("publish", p, ix, nil)
	}
}
func (p *scanPass) exact(scope []*entry, e *entry) bool {
	for _, owner := range scope {
		p.s.indexStats.ClassifierCalls++
		if dependency(e, owner) {
			return true
		}
	}
	return false
}
func (p *scanPass) fallback(scope []*entry, e *entry) bool {
	p.s.indexStats.Fallbacks++
	return p.exact(scope, e)
}
func (p *scanPass) tick() bool {
	if p.work >= p.s.cfg.IndexBudget.ProbeWork {
		p.fail()
		return false
	}
	p.work++
	return true
}

// nominate returns a complete owner union or false; partial results are never used.
func (p *scanPass) nominate(ix *scopeIndex, v *summary) (map[*entry]bool, bool) {
	owners := make(map[*entry]bool)
	for _, e := range ix.receipts[v.receipt] {
		if !p.tick() {
			return nil, false
		}
		owners[e] = true
	}
	for _, f := range v.footprints {
		for _, hit := range ix.resources[f.Key] {
			if !p.tick() {
				return nil, false
			}
			p.s.indexStats.PostingVisits++
			if f.Access == "read" && hit.access == "read" {
				continue
			}
			if f.Range != nil && hit.span != nil && !f.Range.Overlaps(*hit.span) {
				continue
			}
			owners[hit.owner] = true
		}
	}
	return owners, true
}
func (p *scanPass) blocks(scope []*entry, e *entry, active bool) bool {
	result := p.lookup(scope, e, active)
	if p.s.auditDecision != nil {
		p.s.auditDecision(scope, e, result)
	}
	return result
}
func (p *scanPass) lookup(scope []*entry, e *entry, active bool) bool {
	if p.s.cfg.Strategy != Indexed {
		return p.exact(scope, e)
	}
	p.s.indexStats.Queries++
	if p.disabled {
		return p.fallback(scope, e)
	}
	ix := p.scope(active)
	if !ix.built {
		p.build(ix, scope)
	}
	if p.disabled {
		return p.fallback(scope, e)
	}
	v := p.summary(e)
	if p.disabled || v == nil {
		return p.fallback(scope, e)
	}
	if ix.mixed || (ix.hasAuth && ix.auth != v.auth) {
		return p.fallback(scope, e)
	}
	owners, complete := p.nominate(ix, v)
	if !complete {
		return p.fallback(scope, e)
	}
	// Resolve nominees by traversing the current authoritative scope. A hash map
	// cannot set priority, and a canceled-but-still-member owner remains relevant.
	for _, owner := range scope {
		p.s.indexStats.OwnerVisits++
		if owners[owner] {
			p.s.indexStats.ClassifierCalls++
			if dependency(e, owner) {
				return true
			}
		}
	}
	return false
}
