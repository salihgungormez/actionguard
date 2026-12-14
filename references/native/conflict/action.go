// Package conflict provides conservative, logical pair analysis. It never
// authorizes execution, weakens PostgreSQL isolation or schedules transactions.
package conflict

import (
	"actionguard.dev/actionguard/catalog"
	"actionguard.dev/actionguard/compiler"
	"actionguard.dev/actionguard/expr"
	"actionguard.dev/actionguard/postgres"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

const Version = "actionguard.conflict/v1"

// Context is trusted control-plane metadata, NOT an agent-supplied identity claim.
// A snapshot must be attested under the existing catalog fence at execution time.
// DatabaseIdentity is the canonical PostgreSQL system_identifier:database_oid.
type Context struct {
	DatabaseIdentity string `json:"database_identity"`
	Epoch            int64  `json:"epoch"`
	SchemaDigest     string `json:"schema_digest"`
}
type Template struct {
	program    *compiler.Program
	descriptor *catalog.Descriptor
	context    Context
}

func NewTemplate(p *compiler.Program, d *catalog.Descriptor, c Context) (*Template, error) {
	if p == nil || p.Hash() == "" || d == nil {
		return nil, errors.New("validated program and descriptor required")
	}
	if err := d.Match(p); err != nil {
		return nil, err
	}
	if _, err := expr.Scalar(expr.ID, c.DatabaseIdentity); err != nil {
		return nil, errors.New("canonical trusted database identity required")
	}
	if c.Epoch < 1 || len(c.SchemaDigest) != 71 || c.SchemaDigest[:7] != "sha256:" {
		return nil, errors.New("catalog epoch and schema digest required")
	}
	if _, err := hex.DecodeString(c.SchemaDigest[7:]); err != nil {
		return nil, err
	}
	return &Template{p, d, c}, nil
}

// FromPlan obtains metadata from the opaque registered/attested reference plan.
// It does not keep a catalog fence alive or establish freshness by itself.
func FromPlan(plan *postgres.Plan, p *compiler.Program) (*Template, error) {
	if plan == nil || plan.Hash() == "" || p == nil {
		return nil, errors.New("registered plan and program required")
	}
	s := plan.Snapshot()
	if s.ContractDigest != p.Hash() {
		return nil, errors.New("program/plan mismatch")
	}
	d, e := catalog.New(catalog.Definition{Name: s.ContractIR.Catalog, ID: s.Token.CatalogID, Version: s.Token.LogicalVersion, Resources: s.Resources})
	if e != nil {
		return nil, e
	}
	if d.Digest() != s.Token.DescriptorDigest {
		return nil, errors.New("descriptor mismatch")
	}
	return NewTemplate(p, d, Context{s.Token.DatabaseIdentity, s.Token.Epoch, s.Token.SchemaDigest})
}

type PhysicalKey struct {
	Database string `json:"database"`
	Catalog  string `json:"catalog_storage_id"`
	Storage  string `json:"resource_storage_id"`
	Tenant   string `json:"tenant"`
	Tuple    string `json:"tuple_hex"`
}

func (k PhysicalKey) Encode() string { b, _ := json.Marshal(k); return string(b) }

type Span struct {
	Start int64 `json:"start_microseconds"`
	End   int64 `json:"end_microseconds"`
}

type IntervalRelation string

const (
	RangeOverlap  IntervalRelation = "overlap"
	RangeAdjacent IntervalRelation = "adjacent"
	RangeDisjoint IntervalRelation = "disjoint"
	RangeUnknown  IntervalRelation = "unknown"
)

func RangeRelation(a, b *Span) IntervalRelation {
	valid := func(s *Span) bool {
		return s != nil && s.Start >= -62135596800000000 && s.End <= 253402300799999999 && s.Start < s.End
	}
	if !valid(a) || !valid(b) {
		return RangeUnknown
	}
	if a.Start < b.End && b.Start < a.End {
		return RangeOverlap
	}
	if a.End == b.Start || b.End == a.Start {
		return RangeAdjacent
	}
	return RangeDisjoint
}

// Invalid/unknown ranges conservatively overlap in this boolean convenience API.
func (s Span) Overlaps(t Span) bool {
	r := RangeRelation(&s, &t)
	return r == RangeOverlap || r == RangeUnknown
}

type Footprint struct {
	Operation int         `json:"operation"`
	Key       PhysicalKey `json:"key"`
	Kind      string      `json:"kind"`
	Access    string      `json:"access"`
	Predicate string      `json:"predicate"`
	Range     *Span       `json:"range,omitempty"`
	Delta     string      `json:"delta,omitempty"`
	Maximum   string      `json:"maximum,omitempty"`
}
type actionDoc struct {
	Version    string            `json:"version"`
	Context    Context           `json:"context"`
	Catalog    string            `json:"catalog"`
	Descriptor string            `json:"descriptor"`
	Contract   string            `json:"contract_digest"`
	Tenant     string            `json:"tenant"`
	Request    string            `json:"request"`
	Inputs     map[string]string `json:"normalized_inputs"`
	Footprints []Footprint       `json:"footprints"`
}

// Action is opaque. Binding never accepts caller-edited IR or footprint structs.
type Action struct {
	doc       actionDoc
	canonical []byte
	hash      string
}

func (a *Action) Canonical() []byte {
	if a == nil {
		return nil
	}
	return append([]byte(nil), a.canonical...)
}
func (a *Action) Hash() string {
	if a == nil {
		return ""
	}
	return a.hash
}
func (a *Action) Footprints() []Footprint {
	if a == nil {
		return nil
	}
	var d actionDoc
	_ = json.Unmarshal(a.canonical, &d)
	return d.Footprints
}
func (a *Action) receipt() string {
	b, _ := json.Marshal([]string{a.doc.Context.DatabaseIdentity, a.doc.Catalog, a.doc.Tenant, a.doc.Request})
	return string(b)
}
func (t *Template) Bind(data []byte, tenant, request string) (*Action, error) {
	if t == nil || t.program == nil {
		return nil, errors.New("template required")
	}
	if _, e := expr.Scalar(expr.ID, request); e != nil {
		return nil, e
	}
	b, di := t.program.Bind(data, tenant)
	if len(di) > 0 {
		return nil, fmt.Errorf("binding: %v", di)
	}
	var inputs map[string]string
	if e := json.Unmarshal(data, &inputs); e != nil {
		return nil, e
	}
	ir := t.program.IR()
	for _, p := range ir.Parameters {
		v, e := expr.Scalar(p.Type, inputs[p.Name])
		if e != nil {
			return nil, e
		}
		inputs[p.Name] = v.Text
	}
	def := t.descriptor.Definition()
	by := map[string]catalog.Resource{}
	for _, r := range def.Resources {
		by[r.Name] = r
	}
	doc := actionDoc{Version: Version, Context: t.context, Catalog: def.ID, Descriptor: t.descriptor.Digest(), Contract: t.program.Hash(), Tenant: tenant, Request: request, Inputs: inputs, Footprints: []Footprint{}}
	for i, f := range b.Footprints {
		r := by[f.Identity.Resource]
		key, e := catalog.Tuple(f.Identity.Keys, r.KeyArity)
		if e != nil {
			return nil, e
		}
		fp := Footprint{Operation: f.Operation, Key: PhysicalKey{t.context.DatabaseIdentity, def.ID, r.ID, tenant, hex.EncodeToString(key)}, Kind: b.Operations[i].Kind, Access: f.Access, Predicate: f.Predicate, Maximum: r.Max}
		if b.Operations[i].Delta != nil {
			fp.Delta = *b.Operations[i].Delta
		}
		if f.Interval != nil {
			start, e := time.Parse(time.RFC3339Nano, f.Interval.Start)
			if e != nil {
				return nil, e
			}
			end, e := time.Parse(time.RFC3339Nano, f.Interval.End)
			if e != nil {
				return nil, e
			}
			fp.Range = &Span{start.UnixMicro(), end.UnixMicro()}
		}
		doc.Footprints = append(doc.Footprints, fp)
	}
	raw, e := json.Marshal(doc)
	if e != nil {
		return nil, e
	}
	return &Action{doc, raw, catalog.Digest(Version, raw)}, nil
}

// keyRelation proves separation only from unequal literal components. Different
// parameter names do not imply different runtime values.
func keyRelation(a, b []expr.Node) bool {
	if len(a) != len(b) {
		return false
	}
	for i, x := range a {
		y := b[i]
		if x.Op == "literal" && y.Op == "literal" && x.Value != y.Value {
			return true
		}
	}
	return false
}
func Symbolic(a, b *Template) Result {
	if a == nil || b == nil || a.program == nil || b.program == nil || a.descriptor == nil || b.descriptor == nil {
		return result(Unknown, "invalid_template", -1, -1)
	}
	if a.context != b.context || a.descriptor.Digest() != b.descriptor.Digest() {
		return result(Unknown, "unverified_catalog_relationship", -1, -1)
	}
	x, y := a.program.IR(), b.program.IR()
	by := map[string]string{}
	for _, r := range a.descriptor.Definition().Resources {
		by[r.Name] = r.ID
	}
	for _, f := range x.Footprints {
		for _, g := range y.Footprints {
			if f.Access == "read" && g.Access == "read" {
				continue
			}
			if by[f.Resource] == by[g.Resource] && !keyRelation(f.Keys, g.Keys) {
				return result(Unknown, "symbolic_overlap_requires_binding", f.Operation, g.Operation)
			}
		}
	}
	r := result(Conditional, "symbolic_business_separation", -1, -1)
	r.Obligations = append(r.Obligations, Obligation{Kind: "bind_all_inputs_and_tenant"}, Obligation{Kind: "distinct_durable_request_identity"})
	return r
}

// ContextForDescriptor is not inferred from logical catalog version numbers.
func (t *Template) CatalogVersion() string {
	if t == nil {
		return ""
	}
	return t.descriptor.Definition().Version
}
