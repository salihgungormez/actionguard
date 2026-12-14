package compiler_test

import (
	"actionguard.dev/actionguard/compiler"
	"actionguard.dev/actionguard/contract"
	"actionguard.dev/actionguard/expr"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"
)

func TestCanonicalGolden(t *testing.T) {
	p := compiled(t, "counter")
	var reordered map[string]any
	if err := json.Unmarshal(example(t, "counter"), &reordered); err != nil {
		t.Fatal(err)
	}
	// A map encoder orders object members differently from the source structs,
	// recursively, while preserving ordered program lists.
	changedOrder, err := json.Marshal(reordered)
	if err != nil {
		t.Fatal(err)
	}
	recompiled, diagnostics := compiler.Compile(changedOrder)
	if len(diagnostics) != 0 || recompiled.Hash() != p.Hash() {
		t.Fatal("object member order affected canonical digest", diagnostics)
	}
	want, e := os.ReadFile("../examples/counter.ir.json")
	if e != nil {
		t.Fatal(e)
	}
	if !bytes.Equal(bytes.TrimSuffix(want, []byte("\n")), p.Canonical()) {
		t.Fatal("canonical IR changed; review version compatibility before updating fixture")
	}
	want, e = os.ReadFile("../examples/counter.sha256")
	if e != nil {
		t.Fatal(e)
	}
	if string(bytes.TrimSpace(want)) != p.Hash() {
		t.Fatal("digest changed")
	}
	input := append([]byte("actionguard.contract.ir/v1\x00"), p.Canonical()...)
	sum := sha256.Sum256(input)
	if p.Hash() != "sha256:"+hex.EncodeToString(sum[:]) {
		t.Fatal("wrong digest domain")
	}
}

func TestBindingCheckedArithmetic(t *testing.T) {
	s, _ := contract.Parse(example(t, "counter"))
	s.Preconditions = nil
	s.Operations[0].Delta = &expr.Source{Op: "add", Args: []expr.Source{{Op: "param", Name: sp("amount")}, *lit(expr.Int, "1")}}
	source, _ := json.Marshal(s)
	p, d := compiler.Compile(source)
	if len(d) > 0 {
		t.Fatal(d)
	}
	if b, d := p.Bind([]byte(`{"account":"a","amount":"9223372036854775807"}`), "t"); b != nil || len(d) == 0 {
		t.Fatal("dynamic overflow accepted")
	}
	if b, d := p.Bind([]byte(`{"account":"a","amount":"1","x~/y":"1"}`), "t"); b != nil || len(d) != 1 || d[0].Path != "/x~0~1y" {
		t.Fatal("invalid JSON pointer", d)
	}
}

func TestNamedDeclarationOrderAndLiteralNormalization(t *testing.T) {
	counter, _ := contract.Parse(example(t, "counter"))
	book, _ := contract.Parse(example(t, "appointment"))
	counter.Name = "mixed"
	counter.Preconditions = nil
	counter.Parameters = append(counter.Parameters, book.Parameters...)
	counter.Resources = append(counter.Resources, book.Resources...)
	counter.Invariants = append(counter.Invariants, book.Invariants...)
	counter.Operations = append(counter.Operations, book.Operations...)
	data, _ := json.Marshal(counter)
	p, d := compiler.Compile(data)
	if len(d) > 0 {
		t.Fatal(d)
	}
	counter.Resources[0], counter.Resources[1] = counter.Resources[1], counter.Resources[0]
	counter.Invariants[0], counter.Invariants[1] = counter.Invariants[1], counter.Invariants[0]
	data, _ = json.Marshal(counter)
	q, d := compiler.Compile(data)
	if len(d) > 0 || p.Hash() != q.Hash() {
		t.Fatal("named declaration order affected digest", d)
	}
	for _, o := range []*contract.Operation{&book.Operations[0], &book.Operations[1]} {
		o.Start = lit(expr.Instant, "2026-01-01T01:00:00+01:00")
		o.End = lit(expr.Instant, "2026-01-01T02:00:00+01:00")
	}
	data, _ = json.Marshal(book)
	p, d = compiler.Compile(data)
	if len(d) > 0 {
		t.Fatal(d)
	}
	for _, o := range []*contract.Operation{&book.Operations[0], &book.Operations[1]} {
		o.Start = lit(expr.Instant, "2026-01-01T00:00:00Z")
		o.End = lit(expr.Instant, "2026-01-01T01:00:00Z")
	}
	data, _ = json.Marshal(book)
	q, d = compiler.Compile(data)
	if len(d) > 0 || p.Hash() != q.Hash() {
		t.Fatal("instant normalization affected digest", d)
	}
}

func TestStrictSourceFields(t *testing.T) {
	base := example(t, "counter")
	for _, field := range []string{`"footprints":[],`, `"commutes":true,`, `"sql":"UPDATE",`, `"Name":"other",`, `"language":"actionguard/v1",`} {
		source := append([]byte("{"+field), base[1:]...)
		p, d := compiler.Compile(source)
		if p != nil || len(d) == 0 {
			t.Fatalf("accepted forbidden field %s", field)
		}
	}
}
