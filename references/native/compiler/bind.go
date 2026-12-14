package compiler

import (
	"actionguard.dev/actionguard/diagnostic"
	"actionguard.dev/actionguard/expr"
	"actionguard.dev/actionguard/internal/strictjson"
	"actionguard.dev/actionguard/resource"
	"encoding/json"
	"fmt"
	"sort"
)

type ResolvedFootprint struct {
	Operation int                `json:"operation"`
	Identity  resource.Identity  `json:"identity"`
	Access    string             `json:"access"`
	Predicate string             `json:"predicate"`
	Interval  *resource.Interval `json:"interval,omitempty"`
}
type ResolvedOperation struct {
	Kind  string  `json:"kind"`
	Delta *string `json:"delta,omitempty"`
}
type Binding struct {
	ContractHash string              `json:"contract_hash"`
	Footprints   []ResolvedFootprint `json:"footprints"`
	Operations   []ResolvedOperation `json:"operations"`
}

// Bind performs pure input validation and footprint resolution. tenant must come
// from authenticated context supplied by a trusted caller. This is not admission
// authorization and performs no database reads, writes or constraint enforcement.
// No partial binding is returned on any error.
func (p *Program) Bind(data []byte, tenant string) (*Binding, diagnostic.List) {
	var d diagnostic.List
	if p == nil || p.artifact == nil {
		d.Add("binding.program", "", "compiled program required")
		return nil, d
	}
	if _, e := expr.Scalar(expr.ID, tenant); e != nil {
		d.Add("binding.tenant", "/tenant", e.Error())
		return nil, d
	}
	var raw map[string]json.RawMessage
	if e := strictjson.Decode(data, &raw); e != nil {
		d.Add("binding.json", "", e.Error())
		return nil, d
	}
	doc := p.IR()
	params := map[string]expr.Value{}
	known := map[string]bool{}
	for _, x := range doc.Parameters {
		known[x.Name] = true
		b, ok := raw[x.Name]
		path := "/" + x.Name
		if !ok {
			d.Add("binding.missing", path, "parameter required")
			continue
		}
		var s string
		if e := json.Unmarshal(b, &s); e != nil {
			d.Add("binding.type", path, "parameter must be a scalar string")
			continue
		}
		v, e := expr.Scalar(x.Type, s)
		if e != nil {
			d.Add("binding.value", path, e.Error())
		} else {
			params[x.Name] = v
		}
	}
	names := make([]string, 0, len(raw))
	for n := range raw {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		if !known[n] {
			d.Add("binding.unknown", "/"+diagnostic.Segment(n), "undeclared parameter")
		}
	}
	if len(d) > 0 {
		return nil, d
	}
	for i, n := range doc.Preconditions {
		v, e := expr.Eval(n, params, tenant)
		if e != nil {
			d.Add("binding.expression", fmt.Sprintf("/preconditions/%d", i), e.Error())
		} else if v.Text != "true" {
			d.Add("binding.precondition", fmt.Sprintf("/preconditions/%d", i), "input precondition failed")
		}
	}
	if len(d) > 0 {
		return nil, d
	}
	result := &Binding{ContractHash: p.Hash(), Footprints: []ResolvedFootprint{}, Operations: []ResolvedOperation{}}
	for i, f := range doc.Footprints {
		path := fmt.Sprintf("/operations/%d", i)
		identity := resource.Identity{Catalog: doc.Catalog, CatalogVersion: doc.CatalogVersion, Resource: f.Resource, Tenant: tenant, Keys: []string{}}
		for _, n := range f.Keys {
			v, e := expr.Eval(n, params, tenant)
			if e != nil {
				d.Add("binding.expression", path+"/keys", e.Error())
			} else {
				identity.Keys = append(identity.Keys, v.Text)
			}
		}
		if _, e := identity.Encode(); e != nil {
			d.Add("binding.identity", path, e.Error())
		}
		out := ResolvedFootprint{Operation: i, Identity: identity, Access: f.Access, Predicate: f.Selector.Kind}
		if f.Selector.Kind == "overlap" {
			a, e := expr.Eval(*f.Selector.Start, params, tenant)
			b, g := expr.Eval(*f.Selector.End, params, tenant)
			if e != nil || g != nil {
				d.Add("binding.expression", path, "invalid interval expression")
			} else {
				span, e := resource.NewInterval(a.Text, b.Text)
				if e != nil {
					d.Add("binding.range", path, e.Error())
				} else {
					out.Interval = &span
				}
			}
		}
		op := doc.Operations[i]
		resolved := ResolvedOperation{Kind: op.Kind}
		if op.Delta != nil {
			v, e := expr.Eval(*op.Delta, params, tenant)
			if e != nil {
				d.Add("binding.expression", path+"/delta", e.Error())
			} else {
				resolved.Delta = &v.Text
			}
		}
		result.Footprints = append(result.Footprints, out)
		result.Operations = append(result.Operations, resolved)
	}
	if len(d) > 0 {
		return nil, d
	}
	return result, nil
}
