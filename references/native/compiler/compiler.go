// Package compiler separates parsing, semantic analysis, lowering and pure binding.
package compiler

import (
	"actionguard.dev/actionguard/contract"
	"actionguard.dev/actionguard/diagnostic"
	"actionguard.dev/actionguard/expr"
	"actionguard.dev/actionguard/ir"
	"actionguard.dev/actionguard/resource"
	"fmt"
	"sort"
)

// Analysis is opaque: callers cannot alter analyzed declarations before lowering.
type Analysis struct {
	doc   ir.Document
	valid bool
}

// Program can only be populated by successful semantic compilation.
type Program struct{ artifact *ir.Artifact }

func (p *Program) Canonical() []byte {
	if p == nil || p.artifact == nil {
		return nil
	}
	return p.artifact.Canonical()
}
func (p *Program) Hash() string {
	if p == nil || p.artifact == nil {
		return ""
	}
	return p.artifact.Hash()
}
func (p *Program) IR() ir.Document {
	if p == nil || p.artifact == nil {
		return ir.Document{}
	}
	return p.artifact.Snapshot()
}

func Compile(data []byte) (*Program, diagnostic.List) {
	s, d := contract.Parse(data)
	if len(d) > 0 {
		return nil, d
	}
	a, d := Analyze(s)
	if len(d) > 0 {
		return nil, d
	}
	p, e := Lower(a)
	if e != nil {
		return nil, diagnostic.List{{Code: "ir.internal", Path: "", Message: e.Error()}}
	}
	return p, nil
}
func Lower(a *Analysis) (*Program, error) {
	if a == nil || !a.valid {
		return nil, fmt.Errorf("valid analysis required")
	}
	x, e := ir.Build(a.doc)
	if e != nil {
		return nil, e
	}
	return &Program{artifact: x}, nil
}

func Analyze(s *contract.Source) (*Analysis, diagnostic.List) {
	var d diagnostic.List
	if s == nil {
		d.Add("semantic.missing", "", "contract required")
		return nil, d
	}
	if len(s.Parameters) > 64 || len(s.Resources) > 32 || len(s.Invariants) > 32 || len(s.Operations) > 64 || len(s.Preconditions) > 32 {
		d.Add("semantic.limit", "", "declaration count exceeds language limits")
		return nil, d
	}
	if s.Parameters == nil {
		d.Add("declaration.missing", "/parameters", "parameters array required, possibly empty")
	}
	if s.Language != contract.Language {
		d.Add("version.unsupported", "/language", "expected "+contract.Language)
	}
	for _, x := range []struct{ path, value string }{{"/name", s.Name}, {"/catalog", s.Catalog}} {
		if !expr.ValidName(x.value) {
			d.Add("name.invalid", x.path, "expected lowercase name of at most 64 bytes")
		}
	}
	for _, x := range []struct{ path, value string }{{"/version", s.Version}, {"/catalog_version", s.CatalogVersion}} {
		v, e := expr.Scalar(expr.Int, x.value)
		if e != nil || v.Text == "0" || (len(v.Text) > 0 && v.Text[0] == '-') {
			d.Add("version.invalid", x.path, "expected positive canonical int64 string")
		}
	}
	doc := ir.Document{IRVersion: ir.Version, CompilerVersion: ir.CompilerVersion, Language: s.Language, Name: s.Name, Version: s.Version, Catalog: s.Catalog, CatalogVersion: s.CatalogVersion,
		Parameters: append([]contract.Parameter{}, s.Parameters...), Resources: append([]contract.Resource{}, s.Resources...), Invariants: []ir.Invariant{}, Preconditions: []expr.Node{}, Operations: []ir.Operation{}, Footprints: []ir.Footprint{}, Obligations: []ir.Obligation{}}
	params := map[string]expr.Type{}
	for i, p := range s.Parameters {
		path := fmt.Sprintf("/parameters/%d", i)
		if !expr.ValidName(p.Name) {
			d.Add("name.invalid", path+"/name", "invalid parameter name")
		}
		if !expr.ValidType(p.Type) {
			d.Add("type.unsupported", path+"/type", "unsupported parameter type")
		}
		if _, ok := params[p.Name]; ok {
			d.Add("declaration.duplicate", path, "duplicate parameter")
		}
		params[p.Name] = p.Type
	}
	resources := map[string]contract.Resource{}
	if len(s.Resources) == 0 {
		d.Add("resource.missing", "/resources", "at least one resource required")
	}
	for i, r := range s.Resources {
		path := fmt.Sprintf("/resources/%d", i)
		if !expr.ValidName(r.Name) {
			d.Add("name.invalid", path+"/name", "invalid resource name")
		}
		if r.Kind != "counter" && r.Kind != "reservations" {
			d.Add("resource.unsupported", path+"/kind", "expected counter or reservations")
		}
		if r.KeyArity < 1 || r.KeyArity > 4 {
			d.Add("resource.arity", path+"/key_arity", "expected key arity 1..4")
		}
		if _, ok := resources[r.Name]; ok {
			d.Add("declaration.duplicate", path, "duplicate resource identity")
		}
		resources[r.Name] = r
	}
	invariants := map[string]bool{}
	for i, v := range s.Invariants {
		path := fmt.Sprintf("/invariants/%d", i)
		r, ok := resources[v.Resource]
		if !ok {
			d.Add("resource.unknown", path+"/resource", "undeclared resource")
		}
		if invariants[v.Resource] {
			d.Add("invariant.duplicate", path, "exactly one invariant per resource")
		}
		invariants[v.Resource] = true
		out := ir.Invariant{Kind: v.Kind, Resource: v.Resource}
		switch v.Kind {
		case "bounded_counter":
			if ok && r.Kind != "counter" {
				d.Add("invariant.kind", path, "bounded counter requires counter resource")
			}
			if v.Max == nil {
				d.Add("invariant.bound", path+"/max", "nonnegative upper bound required")
			} else {
				x, e := expr.Scalar(expr.Int, *v.Max)
				if e != nil || (len(x.Text) > 0 && x.Text[0] == '-') {
					d.Add("invariant.bound", path+"/max", "upper bound must be nonnegative int64")
				}
				out.Max = x.Text
			}
		case "non_overlapping":
			if ok && r.Kind != "reservations" {
				d.Add("invariant.kind", path, "non-overlap requires reservations resource")
			}
			if v.Max != nil {
				d.Add("invariant.shape", path+"/max", "non-overlap has no counter bound")
			}
		default:
			d.Add("invariant.unsupported", path+"/kind", "unsupported invariant template")
		}
		doc.Invariants = append(doc.Invariants, out)
	}
	// Walk declarations rather than maps to preserve diagnostic order.
	for i, r := range s.Resources {
		if !invariants[r.Name] {
			d.Add("invariant.missing", fmt.Sprintf("/resources/%d", i), "resource requires one invariant")
		}
	}
	for i, g := range s.Preconditions {
		n, e := expr.Analyze(g, params)
		path := fmt.Sprintf("/preconditions/%d", i)
		if e != nil {
			d.Add("expression.invalid", path, e.Error())
		} else if n.Type != expr.Bool {
			d.Add("type.mismatch", path, "precondition must be bool")
		} else {
			doc.Preconditions = append(doc.Preconditions, n)
		}
	}
	used := map[string]bool{}
	mutations := 0
	for i, o := range s.Operations {
		path := fmt.Sprintf("/operations/%d", i)
		r, ok := resources[o.Resource]
		if !ok {
			d.Add("resource.unknown", path+"/resource", "undeclared resource")
		}
		used[o.Resource] = true
		out := ir.Operation{Kind: o.Kind, Resource: o.Resource, Keys: []expr.Node{}}
		if len(o.Keys) > 4 {
			d.Add("resource.arity", path+"/keys", "at most four key components")
		}
		if ok && len(o.Keys) != r.KeyArity {
			d.Add("resource.arity", path+"/keys", "key count differs from resource declaration")
		}
		for j, k := range o.Keys {
			n, e := expr.Analyze(k, params)
			kp := fmt.Sprintf("%s/keys/%d", path, j)
			if e != nil {
				d.Add("expression.invalid", kp, e.Error())
			} else if n.Type != expr.ID || (n.Op != "param" && n.Op != "literal") {
				d.Add("identity.ambiguous", kp, "key must be an id parameter or literal")
			} else {
				out.Keys = append(out.Keys, n)
			}
		}
		access := "read"
		sel := ir.Selector{Kind: "point"}
		switch o.Kind {
		case "read_counter", "add_counter":
			if ok && r.Kind != "counter" {
				d.Add("operation.kind", path, "counter operation requires counter resource")
			}
			if o.Start != nil || o.End != nil {
				d.Add("operation.shape", path, "counter operation cannot have interval bounds")
			}
			if o.Kind == "read_counter" {
				if o.Delta != nil {
					d.Add("operation.shape", path+"/delta", "read cannot mutate counter")
				}
			} else {
				mutations++
				access = "read_write"
				out.Delta = analyzeArg(o.Delta, expr.Int, params, path+"/delta", &d)
				doc.Obligations = append(doc.Obligations, ir.Obligation{Operation: i, Kind: "checked_counter_bounds"})
			}
		case "read_reservations", "reserve_interval":
			if ok && r.Kind != "reservations" {
				d.Add("operation.kind", path, "interval operation requires reservations resource")
			}
			if o.Delta != nil {
				d.Add("operation.shape", path+"/delta", "interval operation cannot have counter delta")
			}
			out.Start = analyzeArg(o.Start, expr.Instant, params, path+"/start", &d)
			out.End = analyzeArg(o.End, expr.Instant, params, path+"/end", &d)
			if out.Start != nil && out.End != nil && expr.Constant(*out.Start) && expr.Constant(*out.End) {
				a, e := expr.Eval(*out.Start, nil, "")
				b, f := expr.Eval(*out.End, nil, "")
				if e == nil && f == nil {
					if _, e = resource.NewInterval(a.Text, b.Text); e != nil {
						d.Add("range.invalid", path, e.Error())
					}
				}
			}
			sel = ir.Selector{Kind: "overlap", Start: out.Start, End: out.End}
			doc.Obligations = append(doc.Obligations, ir.Obligation{Operation: i, Kind: "nonempty_finite_interval"})
			if o.Kind == "reserve_interval" {
				mutations++
				access = "read_write"
				doc.Obligations = append(doc.Obligations, ir.Obligation{Operation: i, Kind: "exclude_existing_overlap"})
			}
		default:
			d.Add("operation.unsupported", path+"/kind", "unsupported declarative operation")
		}
		doc.Operations = append(doc.Operations, out)
		doc.Footprints = append(doc.Footprints, ir.Footprint{Operation: i, Resource: o.Resource, Tenant: "context.tenant", Keys: out.Keys, Access: access, Selector: sel})
	}
	if mutations == 0 {
		d.Add("operation.missing_mutation", "/operations", "action requires at least one mutation")
	}
	for i, r := range s.Resources {
		if !used[r.Name] {
			d.Add("resource.unused", fmt.Sprintf("/resources/%d", i), "unused resource declaration")
		}
	}
	if len(d) > 0 {
		return nil, d
	}
	sort.Slice(doc.Parameters, func(i, j int) bool { return doc.Parameters[i].Name < doc.Parameters[j].Name })
	sort.Slice(doc.Resources, func(i, j int) bool { return doc.Resources[i].Name < doc.Resources[j].Name })
	sort.Slice(doc.Invariants, func(i, j int) bool { return doc.Invariants[i].Resource < doc.Invariants[j].Resource })
	return &Analysis{doc: doc, valid: true}, nil
}
func analyzeArg(s *expr.Source, t expr.Type, params map[string]expr.Type, path string, d *diagnostic.List) *expr.Node {
	if s == nil {
		d.Add("expression.missing", path, "required expression missing")
		return nil
	}
	n, e := expr.Analyze(*s, params)
	if e != nil {
		d.Add("expression.invalid", path, e.Error())
		return nil
	}
	if n.Type != t {
		d.Add("type.mismatch", path, "expected "+string(t))
		return nil
	}
	return &n
}
