package compiler_test

import (
	"actionguard.dev/actionguard/compiler"
	"actionguard.dev/actionguard/contract"
	"actionguard.dev/actionguard/expr"
	"bytes"
	"encoding/json"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/quick"
)

func example(t testing.TB, name string) []byte {
	t.Helper()
	b, e := os.ReadFile("../examples/valid/" + name + ".json")
	if e != nil {
		t.Fatal(e)
	}
	return b
}
func compiled(t testing.TB, name string) *compiler.Program {
	t.Helper()
	p, d := compiler.Compile(example(t, name))
	if len(d) > 0 {
		t.Fatal(d)
	}
	return p
}
func sp(s string) *string { return &s }
func lit(typ expr.Type, v string) *expr.Source {
	return &expr.Source{Op: "literal", Type: typ, Value: sp(v)}
}

func TestExamples(t *testing.T) {
	for _, kind := range []string{"valid", "invalid"} {
		paths, e := filepath.Glob("../examples/" + kind + "/*.json")
		if e != nil || len(paths) == 0 {
			t.Fatal("missing examples", e)
		}
		for _, path := range paths {
			t.Run(filepath.Base(path), func(t *testing.T) {
				b, e := os.ReadFile(path)
				if e != nil {
					t.Fatal(e)
				}
				p, d := compiler.Compile(b)
				if (kind == "valid") != (len(d) == 0 && p != nil) {
					t.Fatalf("kind=%s diagnostics=%v", kind, d)
				}
			})
		}
	}
}

func TestSemanticRejection(t *testing.T) {
	tests := []struct {
		name, code string
		mut        func(*contract.Source)
	}{
		{"language", "version.unsupported", func(s *contract.Source) { s.Language = "actionguard/v99" }},
		{"version", "version.invalid", func(s *contract.Source) { s.Version = "01" }},
		{"catalog_version", "version.invalid", func(s *contract.Source) { s.CatalogVersion = "-1" }},
		{"missing_parameters", "declaration.missing", func(s *contract.Source) { s.Parameters = nil }},
		{"duplicate_parameter", "declaration.duplicate", func(s *contract.Source) { s.Parameters = append(s.Parameters, s.Parameters[0]) }},
		{"unsupported_type", "type.unsupported", func(s *contract.Source) { s.Parameters[0].Type = "float64" }},
		{"invalid_name", "name.invalid", func(s *contract.Source) { s.Resources[0].Name = "a/b" }},
		{"duplicate_resource", "declaration.duplicate", func(s *contract.Source) { s.Resources = append(s.Resources, s.Resources[0]) }},
		{"missing_invariant", "invariant.missing", func(s *contract.Source) { s.Invariants = nil }},
		{"duplicate_invariant", "invariant.duplicate", func(s *contract.Source) { s.Invariants = append(s.Invariants, s.Invariants[0]) }},
		{"negative_bound", "invariant.bound", func(s *contract.Source) { s.Invariants[0].Max = sp("-1") }},
		{"bound_overflow", "invariant.bound", func(s *contract.Source) { s.Invariants[0].Max = sp("9223372036854775808") }},
		{"missing_bound", "invariant.bound", func(s *contract.Source) { s.Invariants[0].Max = nil }},
		{"unsupported_invariant", "invariant.unsupported", func(s *contract.Source) { s.Invariants[0].Kind = "arbitrary_assertion" }},
		{"unknown_resource", "resource.unknown", func(s *contract.Source) { s.Operations[0].Resource = "other" }},
		{"unknown_parameter", "expression.invalid", func(s *contract.Source) { s.Operations[0].Keys[0].Name = sp("missing") }},
		{"key_arity", "resource.arity", func(s *contract.Source) { s.Operations[0].Keys = nil }},
		{"key_type", "identity.ambiguous", func(s *contract.Source) { s.Operations[0].Keys = []expr.Source{*lit(expr.Int, "1")} }},
		{"resource_kind", "operation.kind", func(s *contract.Source) { s.Resources[0].Kind = "reservations" }},
		{"missing_delta", "expression.missing", func(s *contract.Source) { s.Operations[0].Delta = nil }},
		{"wrong_delta", "type.mismatch", func(s *contract.Source) { s.Operations[0].Delta = lit(expr.ID, "artist") }},
		{"unsupported_op", "operation.unsupported", func(s *contract.Source) { s.Operations[0].Kind = "callback" }},
		{"extra_interval", "operation.shape", func(s *contract.Source) { s.Operations[0].Start = lit(expr.Instant, "2026-01-01T00:00:00Z") }},
		{"no_mutation", "operation.missing_mutation", func(s *contract.Source) { s.Operations = nil }},
		{"bool_guard", "type.mismatch", func(s *contract.Source) { s.Preconditions = []expr.Source{*lit(expr.Int, "1")} }},
		{"guard_clock", "expression.invalid", func(s *contract.Source) { s.Preconditions = []expr.Source{{Op: "now"}} }},
		{"limit", "semantic.limit", func(s *contract.Source) { s.Operations = make([]contract.Operation, 65) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, d := contract.Parse(example(t, "counter"))
			if len(d) > 0 {
				t.Fatal(d)
			}
			tt.mut(s)
			a, d := compiler.Analyze(s)
			if a != nil {
				t.Fatal("invalid contract analyzed")
			}
			for _, x := range d {
				if x.Code == tt.code {
					return
				}
			}
			t.Fatalf("missing %s: %v", tt.code, d)
		})
	}
}

func TestRangesAndPredicates(t *testing.T) {
	p := compiled(t, "appointment")
	doc := p.IR()
	if len(doc.Footprints) != 2 || doc.Footprints[0].Access != "read" || doc.Footprints[1].Access != "read_write" {
		t.Fatal(doc.Footprints)
	}
	for _, f := range doc.Footprints {
		if f.Selector.Kind != "overlap" || f.Tenant != "context.tenant" {
			t.Fatal("missing predicate footprint")
		}
	}
	for _, bounds := range [][2]string{{"2026-12-09T14:00:00Z", "2026-12-09T14:00:00Z"}, {"2026-12-09T15:00:00Z", "2026-12-09T14:00:00Z"}} {
		s, _ := contract.Parse(example(t, "appointment"))
		s.Operations[0].Start = lit(expr.Instant, bounds[0])
		s.Operations[0].End = lit(expr.Instant, bounds[1])
		a, d := compiler.Analyze(s)
		if a != nil || len(d) == 0 {
			t.Fatal("invalid static interval accepted")
		}
	}
}

func TestBind(t *testing.T) {
	p := compiled(t, "counter")
	good := []byte(`{"account":"studio_1","amount":"5"}`)
	b, d := p.Bind(good, "tenant_1")
	if len(d) > 0 || b.Operations[0].Delta == nil || *b.Operations[0].Delta != "-5" {
		t.Fatal(b, d)
	}
	for _, raw := range []string{`{}`, `{"account":"x","amount":5}`, `{"account":"x","amount":"-1"}`, `{"account":"x","amount":"0"}`, `{"account":"x","amount":"1","tenant":"spoof"}`, `{"account":"a/b","amount":"1"}`, `{"account":"x","amount":"9223372036854775808"}`, `{"account":"x","account":"y","amount":"1"}`, `null`, `[]`} {
		if b, d := p.Bind([]byte(raw), "tenant_1"); b != nil || len(d) == 0 {
			t.Fatalf("accepted %s", raw)
		}
	}
	if b, d := p.Bind(good, ""); b != nil || len(d) == 0 {
		t.Fatal("empty trusted tenant accepted")
	}
	q := compiled(t, "appointment")
	for _, raw := range []string{`{"artist":"a","start":"2026-12-09T15:00:00Z","end":"2026-12-09T14:00:00Z"}`, `{"artist":"a","start":"2026-12-09T14:00:00.0000001Z","end":"2026-12-09T15:00:00Z"}`} {
		if b, d := q.Bind([]byte(raw), "t"); b != nil || len(d) == 0 {
			t.Fatal("invalid bound interval", raw)
		}
	}
	b, d = q.Bind([]byte(`{"artist":"a","start":"2026-12-09T17:00:00+03:00","end":"2026-12-09T18:00:00+03:00"}`), "t")
	if len(d) > 0 || b.Footprints[0].Interval.Start != "2026-12-09T14:00:00Z" {
		t.Fatal(b, d)
	}
}

func TestCanonicalProperties(t *testing.T) {
	base := example(t, "counter")
	p := compiled(t, "counter")
	property := func(flip bool, padding uint8) bool {
		s, _ := contract.Parse(base)
		if flip {
			s.Parameters[0], s.Parameters[1] = s.Parameters[1], s.Parameters[0]
		}
		data, _ := json.Marshal(s)
		data = append([]byte(strings.Repeat(" ", int(padding))), data...)
		q, d := compiler.Compile(data)
		return len(d) == 0 && q.Hash() == p.Hash() && bytes.Equal(q.Canonical(), p.Canonical())
	}
	if e := quick.Check(property, &quick.Config{MaxCount: 500, Rand: rand.New(rand.NewSource(1))}); e != nil {
		t.Fatal(e)
	}
	s, _ := contract.Parse(base)
	s.Invariants[0].Max = sp("1000001")
	data, _ := json.Marshal(s)
	q, d := compiler.Compile(data)
	if len(d) > 0 || p.Hash() == q.Hash() {
		t.Fatal("bound missing from hash")
	}
	// Copies cannot corrupt future output or pure resolution.
	snapshot := p.IR()
	snapshot.Operations[0].Resource = "corrupt"
	c := p.Canonical()
	c[0] = '!'
	if p.IR().Operations[0].Resource != "credits" || p.Canonical()[0] != '{' {
		t.Fatal("mutable IR escaped")
	}
	s, _ = contract.Parse(base)
	s.Operations = append(s.Operations, s.Operations[0])
	s.Operations[1].Delta = lit(expr.Int, "7")
	data, _ = json.Marshal(s)
	a, _ := compiler.Compile(data)
	s.Operations[0], s.Operations[1] = s.Operations[1], s.Operations[0]
	data, _ = json.Marshal(s)
	z, _ := compiler.Compile(data)
	if a.Hash() == z.Hash() {
		t.Fatal("operation order erased")
	}
}

func TestConcurrentPureAPI(t *testing.T) {
	p := compiled(t, "counter")
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				q, d := compiler.Compile(example(t, "counter"))
				if len(d) > 0 || q.Hash() != p.Hash() {
					t.Error(d)
				}
				if _, d = p.Bind([]byte(`{"account":"a","amount":"1"}`), "tenant"); len(d) > 0 {
					t.Error(d)
				}
				_ = p.IR()
			}
		}()
	}
	wg.Wait()
}

func TestOpaqueInvalidAnalysis(t *testing.T) {
	if _, e := compiler.Lower(new(compiler.Analysis)); e == nil {
		t.Fatal("zero analysis lowered")
	}
	if b, d := new(compiler.Program).Bind([]byte(`{}`), "t"); b != nil || len(d) == 0 {
		t.Fatal("zero program bound")
	}
}

func FuzzCompile(f *testing.F) {
	var compact bytes.Buffer
	if err := json.Compact(&compact, example(f, "counter")); err != nil {
		f.Fatal(err)
	}
	f.Add(append([]byte(nil), compact.Bytes()...))
	compact.Reset()
	if err := json.Compact(&compact, example(f, "appointment")); err != nil {
		f.Fatal(err)
	}
	f.Add(append([]byte(nil), compact.Bytes()...))
	f.Add([]byte(`{"language":"actionguard/v1","language":"x"}`))
	f.Add([]byte(`null`))
	f.Fuzz(func(t *testing.T, data []byte) {
		p, d := compiler.Compile(data)
		q, e := compiler.Compile(data)
		a, _ := json.Marshal(d)
		b, _ := json.Marshal(e)
		if !bytes.Equal(a, b) {
			t.Fatal("nondeterministic diagnostics")
		}
		if len(d) > 0 {
			if p != nil {
				t.Fatal("partial output")
			}
			return
		}
		if p == nil || q == nil || p.Hash() != q.Hash() || !bytes.Equal(p.Canonical(), q.Canonical()) {
			t.Fatal("nondeterministic IR")
		}
		if !json.Valid(p.Canonical()) {
			t.Fatal("invalid canonical JSON")
		}
	})
}

func FuzzBind(f *testing.F) {
	p := compiled(f, "appointment")
	f.Add([]byte(`{"artist":"a","start":"2026-12-09T14:00:00Z","end":"2026-12-09T15:00:00Z"}`), "tenant")
	f.Add([]byte(`null`), "")
	f.Fuzz(func(t *testing.T, b []byte, tenant string) {
		a, d := p.Bind(b, tenant)
		if len(d) > 0 && a != nil {
			t.Fatal("partial binding")
		}
		if a != nil {
			for _, x := range a.Footprints {
				if _, e := x.Identity.Encode(); e != nil {
					t.Fatal(e)
				}
				if x.Interval == nil {
					t.Fatal("lost interval predicate")
				}
			}
		}
	})
}
