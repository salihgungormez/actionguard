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
	"fmt"
	"math/rand"
	"sync"
	"testing"
)

func indexRangePrep(t testing.TB, key, request string, start, end int, epoch int64, tenant string) *Prepared {
	t.Helper()
	a, b := lit(expr.Instant, fmt.Sprintf("2026-12-09T12:%02d:00Z", start)), lit(expr.Instant, fmt.Sprintf("2026-12-09T12:%02d:00Z", end))
	src := contract.Source{Language: contract.Language, Name: "interval", Version: "1", Catalog: "inkwise", CatalogVersion: "1", Parameters: []contract.Parameter{}, Resources: []contract.Resource{{Name: "calendar", Kind: "reservations", KeyArity: 1}}, Invariants: []contract.Invariant{{Kind: "non_overlapping", Resource: "calendar"}}, Operations: []contract.Operation{{Kind: "reserve_interval", Resource: "calendar", Keys: []expr.Source{lit(expr.ID, key)}, Start: &a, End: &b}}}
	raw, _ := json.Marshal(src)
	program, di := compiler.Compile(raw)
	if len(di) > 0 {
		t.Fatal(di)
	}
	d, err := catalog.New(catalog.Definition{Name: "inkwise", ID: "test", Version: "1", Resources: []catalog.Resource{{Name: "calendar", ID: "calendar", Kind: "reservations", KeyArity: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	v, err := conflict.NewTemplate(program, d, conflict.Context{DatabaseIdentity: "123:456", Epoch: epoch, SchemaDigest: catalog.Digest("schema", nil)})
	if err != nil {
		t.Fatal(err)
	}
	aBound, err := v.Bind([]byte("{}"), tenant, request)
	if err != nil {
		t.Fatal(err)
	}
	return &Prepared{action: aBound, charge: 16384, footprints: len(aBound.Footprints())}
}
func ent(p *Prepared, id uint64) *entry {
	return &entry{seq: id, p: p, ctx: context.Background(), state: "queued"}
}
func bare(c Config) *Scheduler { s := &Scheduler{cfg: c}; s.cond = sync.NewCond(&s.mu); return s }
func TestCandidateCoverageExhaustive(t *testing.T) {
	actions := []*Prepared{prep(t, "x", "same"), prep(t, "y", "same"), prep(t, "y", "other"), prep(t, "x", "multi", "y")}
	for _, tenant := range []string{"tenant", "other"} {
		for _, epoch := range []int64{1, 2} {
			for lo := 0; lo < 4; lo++ {
				for hi := lo + 1; hi <= 4; hi++ {
					actions = append(actions, indexRangePrep(t, "x", fmt.Sprintf("r%d%d", lo, hi), lo, hi, epoch, tenant))
				}
			}
		}
	}
	comparisons := 0
	for i, a := range actions {
		for j, b := range actions {
			s := bare(config())
			p := newPass(s)
			owner, q := ent(b, uint64(j+1)), ent(a, uint64(i+100))
			scope := []*entry{owner}
			got := p.blocks(scope, q, true)
			want := dependency(q, owner)
			if got != want {
				t.Fatalf("pair %d %d: %v != %v", i, j, got, want)
			}
			if !p.disabled && !p.a.mixed {
				v := p.summary(q)
				if p.a.auth == v.auth {
					set, complete := p.nominate(&p.a, v)
					if !complete || (want && !set[owner]) {
						t.Fatalf("missing pair %d/%d", i, j)
					}
				}
			}
			comparisons++
		}
	}
	t.Logf("exhaustive pairs=%d actions=%d; includes adjacency, nesting, equal endpoints, duplicate receipts, tenants and epochs", comparisons, len(actions))
}
func TestIndexBudgetFallbackEquivalence(t *testing.T) {
	owners := []*entry{ent(prep(t, "x", "o1"), 1), ent(prep(t, "y", "o2"), 2)}
	for _, budget := range []IndexBudget{{}, {Records: 1, KeyBytes: 1 << 20, ProbeWork: 100}, {Records: 100, KeyBytes: 1, ProbeWork: 100}, {Records: 100, KeyBytes: 1 << 20, ProbeWork: 0}, {Records: 100, KeyBytes: 1 << 20, ProbeWork: 1}} {
		for _, key := range []string{"x", "y", "z"} {
			c := config()
			c.IndexBudget = budget
			s := bare(c)
			p := newPass(s)
			q := ent(prep(t, key, "q"), 3)
			if got, want := p.blocks(owners, q, true), p.exact(owners, q); got != want {
				t.Fatalf("budget %v", budget)
			}
		}
	}
}
func TestMissingEntryNegativeControl(t *testing.T) {
	owner := ent(prep(t, "x", "owner"), 1)
	q := ent(prep(t, "x", "query"), 2)
	s := bare(config())
	p := newPass(s)
	p.build(&p.a, []*entry{owner})
	// Isolated corruption: remove a complete key posting while leaving Ready.
	p.a.resources = map[conflict.PhysicalKey][]posting{}
	if !p.exact([]*entry{owner}, q) {
		t.Fatal("fixture not conflicting")
	}
	if p.blocks([]*entry{owner}, q, true) {
		t.Fatal("negative control did not expose missing nomination")
	}
	t.Log("expected coverage/equivalence violation detected; no production corruption path")
}
func TestIncorrectIntervalFilterNegativeControl(t *testing.T) {
	owner := ent(indexRangePrep(t, "x", "owner", 0, 3, 1, "tenant"), 1)
	q := ent(indexRangePrep(t, "x", "query", 1, 2, 1, "tenant"), 2)
	s := bare(config())
	p := newPass(s)
	p.build(&p.a, []*entry{owner})
	for k, hits := range p.a.resources {
		for i := range hits {
			hits[i].span = &conflict.Span{Start: 0, End: 1}
		}
		p.a.resources[k] = hits
	}
	if !p.exact([]*entry{owner}, q) || p.blocks([]*entry{owner}, q, true) {
		t.Fatal("corruption must be detected as missed real overlap")
	}
	t.Log("expected wrong-boundary nomination violation detected")
}
func TestStaleExtraPostingCannotBlock(t *testing.T) {
	stale := ent(prep(t, "x", "stale"), 1)
	q := ent(prep(t, "x", "query"), 2)
	s := bare(config())
	p := newPass(s)
	p.build(&p.a, []*entry{stale})
	if p.blocks(nil, q, true) {
		t.Fatal("stale physical record changed eligibility")
	}
}
func TestPendingUnionAndCanceledMember(t *testing.T) {
	older := ent(prep(t, "x", "older"), 1)
	q := ent(prep(t, "y", "query", "x"), 2)
	ctx, cancel := context.WithCancel(context.Background())
	older.ctx = ctx
	cancel()
	p := newPass(bare(config()))
	if !p.blocks([]*entry{older}, q, false) {
		t.Fatal("must retain older canceled member until reference removal")
	}
}
func TestIndexInsertionFailureAfterGrant(t *testing.T) {
	c := config()
	c.IndexBudget.Records = 3
	s := bare(c)
	p := newPass(s)
	a, b := ent(prep(t, "a", "a"), 1), ent(prep(t, "a", "b"), 2)
	if p.blocks(nil, a, true) {
		t.Fatal("initial blocked")
	}
	s.active = append(s.active, a)
	p.append(a, true)
	if !p.disabled {
		t.Fatal("test did not exhaust append budget")
	}
	if !p.blocks(s.active, b, true) {
		t.Fatal("partial append fallback missed newly granted owner")
	}
}
func FuzzIndexCoverage(f *testing.F) {
	f.Add(uint64(20261211))
	f.Add(uint64(0))
	f.Fuzz(func(t *testing.T, seed uint64) {
		r := rand.New(rand.NewSource(int64(seed)))
		s := bare(config())
		p := newPass(s)
		owners := []*entry{}
		for i := 0; i < 8; i++ {
			owners = append(owners, ent(prep(t, fmt.Sprint("k", r.Intn(4)), fmt.Sprint("r", i)), uint64(i+1)))
		}
		q := ent(prep(t, fmt.Sprint("k", r.Intn(5)), "q", fmt.Sprint("k", r.Intn(5))), 10)
		if got, want := p.blocks(owners, q, true), p.exact(owners, q); got != want {
			t.Fatalf("seed=%d", seed)
		}
	})
}
func BenchmarkIndexScan(b *testing.B) {
	for _, kind := range []string{"sparse", "dense", "bridge"} {
		for _, strategy := range []Strategy{Pairwise, Indexed} {
			b.Run(kind+"/"+string(strategy), func(b *testing.B) {
				c := config()
				c.Strategy = strategy
				c.Workers = 2
				owners := []*entry{}
				for i := 0; i < 128; i++ {
					key := fmt.Sprint("k", i)
					if kind == "dense" {
						key = "hot"
					}
					extra := []string{}
					if kind == "bridge" {
						extra = []string{"hot"}
					}
					owners = append(owners, ent(prep(b, key, fmt.Sprint("r", i), extra...), uint64(i+1)))
				}
				queries := []*entry{}
				for i := 0; i < 128; i++ {
					key := fmt.Sprint("other", i)
					if kind == "dense" {
						key = "hot"
					}
					if kind == "bridge" {
						key = fmt.Sprint("k", i)
					}
					queries = append(queries, ent(prep(b, key, fmt.Sprint("q", i)), uint64(i+1000)))
				}
				s := bare(c)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					p := newPass(s)
					for _, q := range queries {
						p.blocks(owners, q, false)
					}
				}
				b.StopTimer()
				b.ReportMetric(float64(s.indexStats.ClassifierCalls)/float64(b.N), "classify/op")
				b.ReportMetric(float64(s.indexStats.Builds)/float64(b.N), "builds/op")
				b.ReportMetric(float64(s.indexStats.PostingVisits)/float64(b.N), "postings/op")
				b.ReportMetric(float64(s.indexStats.Fallbacks)/float64(b.N), "fallbacks/op")
			})
		}
	}
}
func TestExplicitPairwiseAndZeroBudget(t *testing.T) {
	for _, strategy := range []Strategy{Pairwise, Indexed} {
		c := config()
		c.Strategy = strategy
		c.IndexBudget = IndexBudget{}
		s, e := newScheduler(c, func(context.Context, *postgres.Bound, postgres.RetryPolicy) postgres.Result { return postgres.Result{} })
		if e != nil {
			t.Fatal(e)
		}
		h := submit(t, s, testctx(t), prep(t, "x", "x"))
		wait(t, testctx(t), h)
		shutdown(t, s)
	}
}

func TestSaturatedPassDoesNotBuild(t *testing.T) {
	s := bare(config())
	s.active = []*entry{ent(prep(t, "a", "a"), 1), ent(prep(t, "b", "b"), 2)}
	s.queue = []*entry{ent(prep(t, "c", "c"), 3), ent(prep(t, "d", "d"), 4)}
	s.dispatchLocked()
	if s.indexStats.Builds != 0 || s.indexStats.ClassifierCalls != 0 || len(s.queue) != 2 {
		t.Fatal(s.indexStats)
	}
}
func BenchmarkIndexBuild(b *testing.B) {
	owners := []*entry{}
	for i := 0; i < 128; i++ {
		owners = append(owners, ent(prep(b, fmt.Sprint("k", i), fmt.Sprint("r", i)), uint64(i+1)))
	}
	s := bare(config())
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		p := newPass(s)
		p.build(&p.a, owners)
	}
}

func TestUnsupportedActionMetadataFallback(t *testing.T) {
	p := newPass(bare(config()))
	owner := ent(prep(t, "x", "o"), 1)
	query := ent(&Prepared{action: nil}, 2)
	if !p.blocks([]*entry{owner}, query, true) || !p.disabled || p.s.indexStats.Fallbacks != 1 {
		t.Fatal("unknown action must use exact classifier and block", p.s.indexStats)
	}
}
