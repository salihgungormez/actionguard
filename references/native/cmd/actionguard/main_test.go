package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestCLI(t *testing.T) {
	var out, err bytes.Buffer
	if c := run(nil, &out, &err); c != 2 {
		t.Fatal(c)
	}
	out.Reset()
	err.Reset()
	if c := run([]string{"../../examples/valid/counter.json"}, &out, &err); c != 0 || !bytes.HasPrefix(out.Bytes(), []byte(`{"ir_version"`)) || !bytes.HasPrefix(err.Bytes(), []byte("sha256:")) {
		t.Fatal(c, out.String(), err.String())
	}
	out.Reset()
	err.Reset()
	if c := run([]string{"../../examples/invalid/duplicate_member.json"}, &out, &err); c != 1 || out.Len() != 0 {
		t.Fatal(c)
	}
	out.Reset()
	err.Reset()
	if c := run([]string{"does-not-exist"}, &out, &err); c != 2 {
		t.Fatal(c)
	}
	p := filepath.Join(t.TempDir(), "oversize.json")
	if e := os.WriteFile(p, bytes.Repeat([]byte(" "), (1<<20)+1), 0600); e != nil {
		t.Fatal(e)
	}
	if c := run([]string{p}, &out, &err); c != 1 {
		t.Fatal(c)
	}
}
