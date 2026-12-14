package conflict

import (
	"encoding/json"
	"math/big"
)

type Class string

const (
	Independent  Class = "proven_independent"
	Coordination Class = "coordination_required"
	Conditional  Class = "conditionally_independent"
	Unknown      Class = "unknown"
)

type Reason struct {
	Code  string `json:"code"`
	Left  int    `json:"left_operation"`
	Right int    `json:"right_operation"`
}
type Obligation struct {
	Kind  string `json:"kind"`
	Key   string `json:"key,omitempty"`
	Lower string `json:"lower,omitempty"`
	Upper string `json:"upper,omitempty"`
}
type Result struct {
	Class       Class        `json:"class"`
	Reasons     []Reason     `json:"reasons"`
	Obligations []Obligation `json:"obligations"`
}

func (r Result) Explain() []byte   { b, _ := json.Marshal(r); return b }
func (r Result) CanOmitEdge() bool { return r.Class == Independent }
func result(c Class, code string, l, r int) Result {
	return Result{c, []Reason{{code, l, r}}, []Obligation{{Kind: "trusted_managed_storage_mapping"}, {Kind: "active_catalog_fence_and_native_constraints"}, {Kind: "failure_free_logical_semantics_only"}, {Kind: "retain_serializable_admission_receipt_and_counter_prelocks"}}}
}
func compatible(a, b *Action) bool {
	return a != nil && b != nil && a.doc.Context == b.doc.Context && a.doc.Catalog == b.doc.Catalog && a.doc.Descriptor == b.doc.Descriptor
}

// SameResource excludes logical generation: a new epoch cannot create a new
// invariant domain. It compares canonical managed physical identity components.
func SameResource(a, b PhysicalKey) bool { return a == b }
func Classify(a, b *Action) Result {
	if a == nil || b == nil || a.Hash() == "" || b.Hash() == "" {
		return result(Unknown, "invalid_action", -1, -1)
	}
	if !compatible(a, b) {
		return result(Unknown, "catalog_or_authority_mismatch", -1, -1)
	}
	if a.receipt() == b.receipt() {
		return result(Coordination, "durable_request_identity", -1, -1)
	}
	reasons := []Reason{}
	for _, x := range a.doc.Footprints {
		for _, y := range b.doc.Footprints {
			if !SameResource(x.Key, y.Key) || (x.Access == "read" && y.Access == "read") {
				continue
			}
			if x.Range != nil && y.Range != nil && !x.Range.Overlaps(*y.Range) {
				continue
			}
			code := "counter_guard_or_read_dependency"
			if x.Range != nil || y.Range != nil {
				code = "interval_write_or_predicate_dependency"
			}
			reasons = append(reasons, Reason{code, x.Operation, y.Operation})
		}
	}
	if len(reasons) == 0 {
		return result(Independent, "disjoint_or_read_only_footprints", -1, -1)
	}
	r := result(Coordination, "overlap_requires_coordination", -1, -1)
	r.Reasons = reasons
	if key, lo, hi, ok := counterWindow(a, b); ok {
		r.Class = Conditional
		r.Obligations = append(r.Obligations, Obligation{Kind: "existing_counter_value_in_window_protected_through_both_actions", Key: key, Lower: lo, Upper: hi})
	}
	return r
}

// Pure additions on ONE shared counter only. All source-order prefix guards of
// both AB and BA must succeed. big.Int is essential: up to 128 int64 additions
// may overflow int64 in the analysis even when the resulting window is empty.
func counterWindow(a, b *Action) (string, string, string, bool) {
	if len(a.doc.Footprints) == 0 || len(b.doc.Footprints) == 0 {
		return "", "", "", false
	}
	key := a.doc.Footprints[0].Key
	maximum := a.doc.Footprints[0].Maximum
	prefixes := func(action *Action) ([]*big.Int, bool) {
		out := []*big.Int{new(big.Int)}
		for _, f := range action.doc.Footprints {
			if f.Kind != "add_counter" || f.Key != key || f.Maximum != maximum {
				return nil, false
			}
			delta, ok := new(big.Int).SetString(f.Delta, 10)
			if !ok {
				return nil, false
			}
			out = append(out, new(big.Int).Add(out[len(out)-1], delta))
		}
		return out, true
	}
	x, ok := prefixes(a)
	if !ok {
		return "", "", "", false
	}
	y, ok := prefixes(b)
	if !ok {
		return "", "", "", false
	}
	min, max := new(big.Int), new(big.Int)
	include := func(z *big.Int) {
		if z.Cmp(min) < 0 {
			min.Set(z)
		}
		if z.Cmp(max) > 0 {
			max.Set(z)
		}
	}
	for _, p := range x {
		include(p)
		include(new(big.Int).Add(y[len(y)-1], p))
	}
	for _, p := range y {
		include(p)
		include(new(big.Int).Add(x[len(x)-1], p))
	}
	bound, ok := new(big.Int).SetString(maximum, 10)
	if !ok {
		return "", "", "", false
	}
	lower := new(big.Int).Neg(min)
	upper := new(big.Int).Sub(bound, max)
	if lower.Cmp(upper) > 0 {
		return "", "", "", false
	}
	return key.Encode(), lower.String(), upper.String(), true
}
