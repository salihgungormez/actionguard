// Package catalog defines the small managed-storage catalog. Logical releases
// never enter a physical resource key. Database authority is in package postgres.
package catalog

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"

	"actionguard.dev/actionguard/compiler"
	"actionguard.dev/actionguard/expr"
)

const Version = "actionguard.catalog/v1"

type Resource struct {
	Name     string `json:"name"`
	ID       string `json:"storage_id"`
	Kind     string `json:"kind"`
	KeyArity int    `json:"key_arity"`
	Max      string `json:"max,omitempty"`
}
type Definition struct {
	Name      string     `json:"name"`
	ID        string     `json:"storage_id"`
	Version   string     `json:"version"`
	Resources []Resource `json:"resources"`
}

// Descriptor cannot be constructed by callers. Every accessor returns a copy.
type Descriptor struct {
	canonical []byte
	digest    string
}

func New(d Definition) (*Descriptor, error) {
	if !expr.ValidName(d.Name) || !Identifier(d.ID) || len(d.ID) > 37 {
		return nil, errors.New("invalid catalog name or stable identity")
	}
	n, e := strconv.ParseInt(d.Version, 10, 64)
	if e != nil || n <= 0 || strconv.FormatInt(n, 10) != d.Version {
		return nil, errors.New("invalid catalog release version")
	}
	if len(d.Resources) == 0 || len(d.Resources) > 32 {
		return nil, errors.New("catalog requires 1..32 resources")
	}
	d.Resources = append([]Resource(nil), d.Resources...)
	names, ids := map[string]bool{}, map[string]bool{}
	for _, r := range d.Resources {
		if !expr.ValidName(r.Name) || !Identifier(r.ID) || names[r.Name] || ids[r.ID] {
			return nil, errors.New("invalid or ambiguous resource identity")
		}
		names[r.Name], ids[r.ID] = true, true
		if r.KeyArity < 1 || r.KeyArity > 4 {
			return nil, errors.New("key arity must be 1..4")
		}
		switch r.Kind {
		case "counter":
			m, e := expr.Scalar(expr.Int, r.Max)
			if e != nil || len(m.Text) == 0 || m.Text[0] == '-' {
				return nil, errors.New("counter maximum must be non-negative int64")
			}
		case "reservations":
			if r.Max != "" {
				return nil, errors.New("reservation maximum unsupported")
			}
		default:
			return nil, errors.New("unsupported resource kind")
		}
	}
	sort.Slice(d.Resources, func(i, j int) bool { return d.Resources[i].Name < d.Resources[j].Name })
	b, e := json.Marshal(d)
	if e != nil {
		return nil, e
	}
	return &Descriptor{b, Digest("actionguard.catalog/v1", b)}, nil
}

// Identifier permits only short ASCII managed identifiers, never SQL fragments.
func Identifier(s string) bool { return len(s) <= 40 && expr.ValidName(s) }
func Digest(domain string, b []byte) string {
	h := sha256.New()
	h.Write([]byte(domain))
	h.Write([]byte{0})
	h.Write(b)
	return "sha256:" + hex.EncodeToString(h.Sum(nil))
}
func (d *Descriptor) Canonical() []byte {
	if d == nil {
		return nil
	}
	return append([]byte(nil), d.canonical...)
}
func (d *Descriptor) Digest() string {
	if d == nil {
		return ""
	}
	return d.digest
}
func (d *Descriptor) Definition() Definition {
	var out Definition
	if d != nil {
		_ = json.Unmarshal(d.canonical, &out)
	}
	return out
}
func (d *Descriptor) Match(p *compiler.Program) error {
	if d == nil || p == nil || p.Hash() == "" {
		return errors.New("validated descriptor and program required")
	}
	c, a := d.Definition(), p.IR()
	if a.Catalog != c.Name || a.CatalogVersion != c.Version {
		return errors.New("contract catalog release mismatch")
	}
	by := map[string]Resource{}
	for _, r := range c.Resources {
		by[r.Name] = r
	}
	for _, r := range a.Resources {
		x, ok := by[r.Name]
		if !ok || x.Kind != r.Kind || x.KeyArity != r.KeyArity {
			return fmt.Errorf("resource mapping mismatch: %s", r.Name)
		}
	}
	for _, v := range a.Invariants {
		r := by[v.Resource]
		switch v.Kind {
		case "bounded_counter":
			if r.Kind != "counter" || r.Max != v.Max {
				return errors.New("counter invariant mismatch")
			}
		case "non_overlapping":
			if r.Kind != "reservations" {
				return errors.New("interval invariant mismatch")
			}
		default:
			return errors.New("unsupported invariant")
		}
	}
	return nil
}

// Evolution deliberately supports only a new logical release and counter-bound
// changes. No removal, rename, kind/arity change or identity reallocation.
func (d *Descriptor) Evolution(next *Descriptor) error {
	if d == nil || next == nil {
		return errors.New("descriptor required")
	}
	a, b := d.Definition(), next.Definition()
	av, _ := strconv.ParseInt(a.Version, 10, 64)
	bv, _ := strconv.ParseInt(b.Version, 10, 64)
	if a.Name != b.Name || a.ID != b.ID || bv <= av || len(a.Resources) != len(b.Resources) {
		return errors.New("unsupported catalog evolution")
	}
	for i, x := range a.Resources {
		y := b.Resources[i]
		if x.Name != y.Name || x.ID != y.ID || x.Kind != y.Kind || x.KeyArity != y.KeyArity {
			return errors.New("stable resource mapping cannot change")
		}
	}
	return nil
}

// Tuple is a prefix-free physical key projection. It contains no generation.
func Tuple(keys []string, arity int) ([]byte, error) {
	if arity < 1 || arity > 4 || len(keys) != arity {
		return nil, errors.New("invalid key arity")
	}
	b := binary.BigEndian.AppendUint32(nil, uint32(arity))
	for _, s := range keys {
		v, e := expr.Scalar(expr.ID, s)
		if e != nil {
			return nil, e
		}
		b = binary.BigEndian.AppendUint32(b, uint32(len(v.Text)))
		b = append(b, v.Text...)
	}
	return b, nil
}

// ValidTuple validates stored keys during activation and migration.
func ValidTuple(b []byte, arity int) bool {
	if arity < 1 || arity > 4 || len(b) < 4 || binary.BigEndian.Uint32(b) != uint32(arity) {
		return false
	}
	b = b[4:]
	for i := 0; i < arity; i++ {
		if len(b) < 4 {
			return false
		}
		n := binary.BigEndian.Uint32(b)
		b = b[4:]
		if n > uint32(len(b)) {
			return false
		}
		if _, e := expr.Scalar(expr.ID, string(b[:n])); e != nil {
			return false
		}
		b = b[n:]
	}
	return len(b) == 0
}
