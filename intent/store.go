//go:build darwin || linux

// Package intent persists bounded complete intentions; it never executes them.
package intent

import (
	"actionguard.dev/actionguard/expr"
	"actionguard.dev/experimental-core/internal/wirejson"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
)

const Version = "actionguard.intent/v1"

var (
	ErrInvalid = errors.New("invalid intention or private store")
	ErrBusy    = errors.New("intention store busy")
	ErrFull    = errors.New("intention store full")
	ErrCorrupt = errors.New("intention record corrupt")
)

type Record struct {
	Version     string          `json:"version"`
	Tenant      string          `json:"tenant"`
	Key         string          `json:"request_key"`
	Contract    string          `json:"contract_digest"`
	Plan        string          `json:"plan_digest"`
	Fingerprint string          `json:"fingerprint"`
	Inputs      json.RawMessage `json:"inputs"`
}
type envelope struct {
	Record Record `json:"record"`
	Digest string `json:"digest"`
}
type Store struct {
	mu    sync.Mutex
	root  string
	limit int
	// Unexported per-store fault seam; production always uses File.Sync.
	syncFile func(*os.File) error
}

func validDigest(s string) bool {
	if len(s) != 71 || !strings.HasPrefix(s, "sha256:") || s != strings.ToLower(s) {
		return false
	}
	_, e := hex.DecodeString(s[7:])
	return e == nil
}
func canonical(r Record) (Record, []byte, error) {
	if r.Version != Version || !validDigest(r.Contract) || !validDigest(r.Plan) || !validDigest(r.Fingerprint) || len(r.Inputs) > 256*1024 {
		return r, nil, ErrInvalid
	}
	for _, v := range []string{r.Tenant, r.Key} {
		if _, e := expr.Scalar(expr.ID, v); e != nil {
			return r, nil, ErrInvalid
		}
	}
	var inputs map[string]string
	if e := wirejson.Decode(r.Inputs, &inputs); e != nil || inputs == nil || len(inputs) > 64 {
		return r, nil, ErrInvalid
	}
	r.Inputs, _ = json.Marshal(inputs)
	if len(r.Inputs) > 256*1024 {
		return r, nil, ErrInvalid
	}
	b, e := json.Marshal(r)
	return r, b, e
}
func recordDigest(b []byte) string {
	h := sha256.Sum256(append([]byte("actionguard.intent-envelope/v1\x00"), b...))
	return "sha256:" + hex.EncodeToString(h[:])
}
func name(tenant, key, fp string) string {
	h := sha256.Sum256([]byte(tenant + "\x00" + key + "\x00" + fp))
	return hex.EncodeToString(h[:]) + ".json"
}
func New(root string, limit int) (*Store, error) {
	if !filepath.IsAbs(root) || limit < 1 || limit > 4096 {
		return nil, ErrInvalid
	}
	root = filepath.Clean(root)
	if e := os.Mkdir(root, 0700); e != nil && !os.IsExist(e) {
		return nil, e
	}
	st, e := os.Lstat(root)
	if e != nil || !st.IsDir() || st.Mode()&os.ModeSymlink != 0 || st.Mode().Perm()&0077 != 0 {
		return nil, ErrInvalid
	}
	if sys, ok := st.Sys().(*syscall.Stat_t); !ok || int(sys.Uid) != os.Geteuid() {
		return nil, ErrInvalid
	}
	// Also repeat the parent barrier when an earlier New left a visible root
	// but returned a synchronization error.
	{
		d, e := os.Open(filepath.Dir(root))
		if e != nil {
			return nil, e
		}
		e = d.Sync()
		ce := d.Close()
		if e != nil {
			return nil, e
		}
		if ce != nil {
			return nil, ce
		}
	}
	return &Store{root: root, limit: limit, syncFile: func(f *os.File) error { return f.Sync() }}, nil
}
func (s *Store) Save(r Record) error {
	if s == nil || s.root == "" || s.syncFile == nil {
		return ErrInvalid
	}
	r, b, e := canonical(r)
	if e != nil {
		return e
	}
	if !s.mu.TryLock() {
		return ErrBusy
	}
	defer s.mu.Unlock()
	lock, e := os.OpenFile(filepath.Join(s.root, ".lock"), os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW, 0600)
	if e != nil {
		return e
	}
	defer lock.Close()
	st, e := lock.Stat()
	if e != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 {
		return ErrInvalid
	}
	if e = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); e != nil {
		return ErrBusy
	}
	defer syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
	file := filepath.Join(s.root, name(r.Tenant, r.Key, r.Fingerprint))
	if _, e = os.Lstat(file); e == nil {
		old, e := s.Load(r.Tenant, r.Key, r.Fingerprint)
		if e != nil {
			return e
		}
		_, ob, _ := canonical(old)
		if !bytes.Equal(ob, b) {
			return ErrCorrupt
		}
		// A previous Save may have returned an fsync error after leaving a
		// complete visible file. Visibility alone never establishes durability.
		f, err := os.OpenFile(file, os.O_RDWR|syscall.O_NOFOLLOW, 0)
		if err != nil {
			return err
		}
		err = s.syncFile(f)
		ce := f.Close()
		if err != nil {
			return err
		}
		if ce != nil {
			return ce
		}
		return s.syncDirectory()
	} else if !os.IsNotExist(e) {
		return e
	}
	dir, e := os.Open(s.root)
	if e != nil {
		return e
	}
	entries, e := dir.ReadDir(s.limit + 2)
	ce := dir.Close()
	if e != nil && e != io.EOF {
		return e
	}
	if ce != nil {
		return ce
	}
	n := 0
	for _, v := range entries {
		if v.Name() == ".lock" {
			continue
		}
		if !validName(v.Name()) || v.IsDir() || v.Type()&os.ModeSymlink != 0 {
			return ErrInvalid
		}
		n++
	}
	if n >= s.limit {
		return ErrFull
	}
	f, e := os.OpenFile(file, os.O_CREATE|os.O_EXCL|os.O_WRONLY|syscall.O_NOFOLLOW, 0600)
	if e != nil {
		return e
	}
	raw, _ := json.Marshal(envelope{r, recordDigest(b)})
	_, e = f.Write(raw)
	if e == nil {
		e = s.syncFile(f)
	}
	ce = f.Close()
	if e != nil {
		return e
	}
	if ce != nil {
		return ce
	}
	return s.syncDirectory()
}
func (s *Store) syncDirectory() error {
	dir, e := os.Open(s.root)
	if e != nil {
		return e
	}
	e = s.syncFile(dir)
	ce := dir.Close()
	if e != nil {
		return e
	}
	return ce
}
func validName(n string) bool {
	if len(n) != 69 || !strings.HasSuffix(n, ".json") {
		return false
	}
	b, e := hex.DecodeString(n[:64])
	return e == nil && len(b) == 32 && strings.ToLower(n) == n
}
func (s *Store) Load(tenant, key, fp string) (Record, error) {
	if s == nil || s.root == "" || s.syncFile == nil || !validDigest(fp) {
		return Record{}, ErrInvalid
	}
	for _, v := range []string{tenant, key} {
		if _, e := expr.Scalar(expr.ID, v); e != nil {
			return Record{}, ErrInvalid
		}
	}
	f, e := os.OpenFile(filepath.Join(s.root, name(tenant, key, fp)), os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if e != nil {
		return Record{}, e
	}
	defer f.Close()
	st, e := f.Stat()
	if e != nil || !st.Mode().IsRegular() || st.Size() > 512*1024 || st.Mode().Perm()&0077 != 0 {
		return Record{}, ErrCorrupt
	}
	b, e := io.ReadAll(io.LimitReader(f, 512*1024+1))
	if e != nil {
		return Record{}, e
	}
	var env envelope
	if wirejson.Decode(b, &env) != nil {
		return Record{}, ErrCorrupt
	}
	r, raw, e := canonical(env.Record)
	if e != nil || env.Digest != recordDigest(raw) || r.Tenant != tenant || r.Key != key || r.Fingerprint != fp {
		return Record{}, ErrCorrupt
	}
	return r, nil
}

// Page discovers complete saved intentions without observing or executing SQL.
// It returns at most16records; cursor is an opaque sorted filename, not authority.
func (s *Store) Page(after string, limit int) ([]Record, string, error) {
	if s == nil || s.root == "" || s.syncFile == nil || limit < 1 || limit > 16 || (after != "" && !validName(after)) {
		return nil, "", ErrInvalid
	}
	if !s.mu.TryLock() {
		return nil, "", ErrBusy
	}
	defer s.mu.Unlock()
	lock, e := os.OpenFile(filepath.Join(s.root, ".lock"), os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW, 0600)
	if e != nil {
		return nil, "", e
	}
	defer lock.Close()
	st, e := lock.Stat()
	if e != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 {
		return nil, "", ErrInvalid
	}
	if e = syscall.Flock(int(lock.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); e != nil {
		return nil, "", ErrBusy
	}
	defer syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
	dir, e := os.Open(s.root)
	if e != nil {
		return nil, "", e
	}
	entries, e := dir.ReadDir(s.limit + 2)
	dir.Close()
	if e != nil && e != io.EOF {
		return nil, "", e
	}
	names := []string{}
	for _, v := range entries {
		if v.Name() == ".lock" {
			continue
		}
		if !validName(v.Name()) || v.IsDir() || v.Type()&os.ModeSymlink != 0 {
			return nil, "", ErrCorrupt
		}
		names = append(names, v.Name())
	}
	if len(names) > s.limit {
		return nil, "", ErrFull
	}
	sort.Strings(names)
	out := []Record{}
	next := ""
	for _, n := range names {
		if n <= after {
			continue
		}
		if len(out) == limit {
			return out, next, nil
		}
		f, e := os.OpenFile(filepath.Join(s.root, n), os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
		if e != nil {
			return nil, "", e
		}
		st, e := f.Stat()
		if e != nil || !st.Mode().IsRegular() || st.Size() > 512*1024 || st.Mode().Perm()&0077 != 0 {
			f.Close()
			return nil, "", ErrCorrupt
		}
		b, e := io.ReadAll(io.LimitReader(f, 512*1024+1))
		f.Close()
		if e != nil {
			return nil, "", e
		}
		var env envelope
		if wirejson.Decode(b, &env) != nil {
			return nil, "", ErrCorrupt
		}
		r, raw, e := canonical(env.Record)
		if e != nil || env.Digest != recordDigest(raw) || name(r.Tenant, r.Key, r.Fingerprint) != n {
			return nil, "", ErrCorrupt
		}
		out = append(out, r)
		next = n
	}
	return out, "", nil
}
