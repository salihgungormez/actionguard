package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSecretFileBoundsAndAmbiguity(t *testing.T) {
	p := filepath.Join(t.TempDir(), "secret")
	if e := os.WriteFile(p, []byte("test-token\n"), 0600); e != nil {
		t.Fatal(e)
	}
	t.Setenv("AG_TEST", "")
	t.Setenv("AG_TEST_FILE", p)
	if v, e := configuredSecret("AG_TEST"); e != nil || v != "test-token" {
		t.Fatal(v, e)
	}
	t.Setenv("AG_TEST", "do-not-print")
	if _, e := configuredSecret("AG_TEST"); e == nil {
		t.Fatal("ambiguous secret accepted")
	}
	t.Setenv("AG_TEST", "")
	link := p + "-link"
	os.Symlink(p, link)
	t.Setenv("AG_TEST_FILE", link)
	if _, e := configuredSecret("AG_TEST"); e == nil {
		t.Fatal("followed secret symlink")
	}
	t.Setenv("AG_TEST_FILE", p)
	os.WriteFile(p, []byte(strings.Repeat("x", 16385)), 0600)
	if _, e := configuredSecret("AG_TEST"); e == nil {
		t.Fatal("oversize secret")
	}
}
