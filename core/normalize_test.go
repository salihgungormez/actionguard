package core

import (
	"actionguard.dev/actionguard/compiler"
	"bytes"
	"testing"
)

func TestEquivalentScalarSpellings(t *testing.T) {
	p, di := compiler.Compile([]byte(`{"language":"actionguard/v1","name":"reserve","version":"1","catalog":"inkwise","catalog_version":"1","parameters":[{"name":"key","type":"id"},{"name":"start","type":"instant"},{"name":"end","type":"instant"}],"resources":[{"name":"calendar","kind":"reservations","key_arity":1}],"invariants":[{"kind":"non_overlapping","resource":"calendar"}],"operations":[{"kind":"reserve_interval","resource":"calendar","keys":[{"op":"param","name":"key"}],"start":{"op":"param","name":"start"},"end":{"op":"param","name":"end"}}]}`))
	if len(di) != 0 {
		t.Fatal(di)
	}
	a, e := normalizedInputs(p, []byte(`{"key":"a","start":"2026-12-12T12:00:00Z","end":"2026-12-12T13:00:00Z"}`))
	if e != nil {
		t.Fatal(e)
	}
	b, e := normalizedInputs(p, []byte(`{"end":"2026-12-12T16:00:00+03:00","start":"2026-12-12T15:00:00+03:00","key":"a"}`))
	if e != nil || !bytes.Equal(a, b) {
		t.Fatal("same native identity had different stored input", string(a), string(b), e)
	}
	if _, e = normalizedInputs(p, []byte(`{"key":"a","key":"b"}`)); e == nil {
		t.Fatal("ambiguity")
	}
}
