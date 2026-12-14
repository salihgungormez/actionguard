package compiler_test

import (
	"actionguard.dev/actionguard/compiler"
	"actionguard.dev/actionguard/contract"
	"bytes"
	"testing"
)

func TestAuditAnalysisAndNestedSnapshotsDoNotAliasSource(t *testing.T) {
	source, d := contract.Parse(example(t, "counter"))
	if len(d) > 0 {
		t.Fatal(d)
	}
	analysis, d := compiler.Analyze(source)
	if len(d) > 0 {
		t.Fatal(d)
	}
	*source.Operations[0].Keys[0].Name = "changed"
	source.Parameters[0].Name = "changed"
	*source.Invariants[0].Max = "0"
	p, err := compiler.Lower(analysis)
	if err != nil {
		t.Fatal(err)
	}
	before := p.Canonical()
	snapshot := p.IR()
	snapshot.Operations[0].Delta.Args[1].Name = "changed"
	snapshot.Footprints[0].Keys[0].Name = "changed"
	snapshot.Preconditions[0].Args[1].Name = "changed"
	snapshot.Resources[0].KeyArity = 4
	if !bytes.Equal(before, p.Canonical()) {
		t.Fatal("snapshot altered canonical state")
	}
	if _, d = p.Bind([]byte(`{"account":"a","amount":"1"}`), "tenant"); len(d) > 0 {
		t.Fatal("source/snapshot mutation corrupted binding", d)
	}
}
