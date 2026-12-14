package intent

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/quick"
)

func rec(key string) Record {
	d := "sha256:" + strings.Repeat("a", 64)
	return Record{Version, "tenant", key, d, d, d, []byte(`{"amount":"1"}`)}
}
func TestStoreDurabilityAndBounds(t *testing.T) {
	s, e := New(filepath.Join(t.TempDir(), "intents"), 1)
	if e != nil {
		t.Fatal(e)
	}
	r := rec("a")
	if e = s.Save(r); e != nil {
		t.Fatal(e)
	}
	if e = s.Save(r); e != nil {
		t.Fatal(e)
	}
	v, e := s.Load(r.Tenant, r.Key, r.Fingerprint)
	if e != nil || string(v.Inputs) != string(r.Inputs) {
		t.Fatal(v, e)
	}
	if e = s.Save(rec("b")); e != ErrFull {
		t.Fatal(e)
	}
	v.Inputs[0] = 'x'
	if _, e = s.Load(r.Tenant, r.Key, r.Fingerprint); e != nil {
		t.Fatal("load alias", e)
	}
}
func TestCorruptionAndSymlink(t *testing.T) {
	s, _ := New(filepath.Join(t.TempDir(), "i"), 2)
	r := rec("a")
	if e := s.Save(r); e != nil {
		t.Fatal(e)
	}
	p := filepath.Join(s.root, name(r.Tenant, r.Key, r.Fingerprint))
	if e := os.WriteFile(p, []byte(`{"record":{}}`), 0600); e != nil {
		t.Fatal(e)
	}
	if _, e := s.Load(r.Tenant, r.Key, r.Fingerprint); e != ErrCorrupt {
		t.Fatal(e)
	}
	os.Remove(p)
	os.Symlink("/dev/null", p)
	if _, e := s.Load(r.Tenant, r.Key, r.Fingerprint); e == nil {
		t.Fatal("symlink followed")
	}
}
func TestCooperatingWriters(t *testing.T) {
	root := filepath.Join(t.TempDir(), "i")
	a, _ := New(root, 4)
	b, _ := New(root, 4)
	var wg sync.WaitGroup
	for _, s := range []*Store{a, b} {
		wg.Add(1)
		go func(s *Store) {
			defer wg.Done()
			e := s.Save(rec("a"))
			if e != nil && e != ErrBusy {
				t.Error(e)
			}
		}(s)
	}
	wg.Wait()
	if _, e := a.Load("tenant", "a", rec("a").Fingerprint); e != nil {
		t.Fatal(e)
	}
}
func TestRejectAmbiguity(t *testing.T) {
	s, _ := New(filepath.Join(t.TempDir(), "i"), 2)
	r := rec("a")
	r.Inputs = []byte(`{"x":"1","x":"2"}`)
	if e := s.Save(r); e == nil {
		t.Fatal("ambiguous intention")
	}
}
func TestPageBoundedAndNeverExecutes(t *testing.T) {
	s, _ := New(filepath.Join(t.TempDir(), "i"), 4)
	for _, k := range []string{"a", "b", "c"} {
		if e := s.Save(rec(k)); e != nil {
			t.Fatal(e)
		}
	}
	first, cursor, e := s.Page("", 2)
	if e != nil || len(first) != 2 || cursor == "" {
		t.Fatal(first, cursor, e)
	}
	last, next, e := s.Page(cursor, 2)
	if e != nil || len(last) != 1 || next != "" {
		t.Fatal(last, next, e)
	}
	if _, _, e = s.Page("", 17); e != ErrInvalid {
		t.Fatal(e)
	}
}
func FuzzCanonicalIntent(f *testing.F) {
	f.Add(`{"amount":"1"}`)
	f.Add(`{"x":"1","x":"2"}`)
	f.Fuzz(func(t *testing.T, input string) {
		if len(input) > 512*1024 {
			return
		}
		r := rec("fuzz")
		r.Inputs = []byte(input)
		_, a, e := canonical(r)
		_, b, e2 := canonical(r)
		if (e == nil) != (e2 == nil) || string(a) != string(b) {
			t.Fatal("nondeterministic intent encoding")
		}
	})
}

// A complete visible record left after either failed fsync is not permission
// to dispatch. Repeated Save must reestablish BOTH durability barriers.
func TestRetrySaveReestablishesDurability(t *testing.T) {
	for _, failDirectory := range []bool{false, true} {
		t.Run(map[bool]string{false: "file", true: "directory"}[failDirectory], func(t *testing.T) {
			s, e := New(filepath.Join(t.TempDir(), "intent"), 2)
			if e != nil {
				t.Fatal(e)
			}
			fault := errors.New("controlled fsync failure")
			files, dirs := 0, 0
			fail := true
			s.syncFile = func(f *os.File) error {
				st, e := f.Stat()
				if e != nil {
					return e
				}
				if st.IsDir() {
					dirs++
				} else {
					files++
				}
				if fail && st.IsDir() == failDirectory {
					return fault
				}
				return f.Sync()
			}
			r := rec("same")
			if e := s.Save(r); !errors.Is(e, fault) {
				t.Fatalf("first save: %v", e)
			}
			if e := s.Save(r); !errors.Is(e, fault) {
				t.Fatalf("existing visible file bypassed failed durability: %v", e)
			}
			fail = false
			beforeFiles, beforeDirs := files, dirs
			if e := s.Save(r); e != nil {
				t.Fatal(e)
			}
			if files != beforeFiles+1 || dirs != beforeDirs+1 {
				t.Fatal("retry omitted file or directory barrier", files, dirs)
			}
			if _, e := s.Load(r.Tenant, r.Key, r.Fingerprint); e != nil {
				t.Fatal(e)
			}
		})
	}
}

func TestZeroStoreFailsClosed(t *testing.T) {
	var s Store
	if e := s.Save(rec("zero")); e != ErrInvalid {
		t.Fatal(e)
	}
	if _, e := s.Load("tenant", "zero", rec("zero").Fingerprint); e != ErrInvalid {
		t.Fatal(e)
	}
	if _, _, e := s.Page("", 1); e != ErrInvalid {
		t.Fatal(e)
	}
}

func TestCanonicalProperty(t *testing.T) {
	property := func(a, b string) bool {
		r := rec("property")
		r.Inputs, _ = json.Marshal(map[string]string{"b": b, "a": a})
		first, raw, e := canonical(r)
		if e != nil {
			return false
		}
		_, again, e := canonical(first)
		return e == nil && string(raw) == string(again)
	}
	if e := quick.Check(property, &quick.Config{MaxCount: 100}); e != nil {
		t.Fatal(e)
	}
}
