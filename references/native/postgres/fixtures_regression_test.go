package postgres

import (
	"encoding/json"
	"reflect"
	"testing"

	"actionguard.dev/actionguard/catalog"
	"actionguard.dev/actionguard/compiler"
	"actionguard.dev/actionguard/contract"
)

func fixtureDescriptor(t *testing.T, max string) *catalog.Descriptor {
	t.Helper()
	d, e := catalog.New(catalog.Definition{Name: "inkwise", ID: "fixture", Version: "1", Resources: []catalog.Resource{{Name: "credits", ID: "credits", Kind: "counter", KeyArity: 1, Max: max}, {Name: "calendar", ID: "calendar", Kind: "reservations", KeyArity: 1}, {Name: "unrelated", ID: "unrelated", Kind: "counter", KeyArity: 2, Max: "123"}}})
	if e != nil {
		t.Fatal(e)
	}
	return d
}
func TestIntegrationFixtureSources(t *testing.T) {
	for _, tc := range []struct {
		name, max string
		ops       []contract.Operation
		resources []string
	}{
		{"counter_only", "10", []contract.Operation{add()}, []string{"credits"}},
		{"counter_reads", "10", []contract.Operation{readCounter(), add()}, []string{"credits"}},
		{"zero_bound", "0", []contract.Operation{add()}, []string{"credits"}},
		{"max_bound", "9223372036854775807", []contract.Operation{add()}, []string{"credits"}},
		{"reservations_only", "10", []contract.Operation{reserve()}, []string{"calendar"}},
		{"reservation_predicate", "10", []contract.Operation{readReservations(), reserve()}, []string{"calendar"}},
		{"mixed", "10", []contract.Operation{add(), reserve()}, []string{"calendar", "credits"}},
		{"repeated_counter", "10", []contract.Operation{add(), add()}, []string{"credits"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := fixtureDescriptor(t, tc.max)
			src := fixtureSource(d, tc.name, tc.ops...)
			raw, e := json.Marshal(src)
			if e != nil {
				t.Fatal(e)
			}
			p, di := compiler.Compile(raw)
			if len(di) > 0 {
				t.Fatalf("integration source rejected before registration: %v", di)
			}
			if e = d.Match(p); e != nil {
				t.Fatal("fixture differs from catalog:", e)
			}
			names := []string{}
			for _, r := range p.IR().Resources {
				names = append(names, r.Name)
			}
			if !reflect.DeepEqual(names, tc.resources) {
				t.Fatalf("declarations %v want %v", names, tc.resources)
			}
			if !reflect.DeepEqual(src.Operations, tc.ops) {
				t.Fatal("fixture changed operation order or payload")
			}
			if len(src.Invariants) != len(tc.resources) {
				t.Fatal("invariant coverage mismatch")
			}
		})
	}
}
func TestFixtureKeepsUnusedResourceRejection(t *testing.T) {
	d := fixtureDescriptor(t, "10")
	src := fixtureSource(d, "invalid_extra", add(), reserve())
	src.Operations = []contract.Operation{add()}
	raw, e := json.Marshal(src)
	if e != nil {
		t.Fatal(e)
	}
	p, di := compiler.Compile(raw)
	for _, v := range di {
		if v.Code == "resource.unused" && p == nil {
			return
		}
	}
	t.Fatalf("unused resource no longer rejected: %v", di)
}

func TestFixtureUsesRegisteredArityAndBounds(t *testing.T) {
	d := fixtureDescriptor(t, "10")
	o := add()
	o.Resource = "unrelated"
	o.Keys = append(o.Keys, node("param", "unused"))
	src := fixtureSource(d, "two_counters", add(), o)
	raw, e := json.Marshal(src)
	if e != nil {
		t.Fatal(e)
	}
	p, di := compiler.Compile(raw)
	if len(di) > 0 {
		t.Fatal(di)
	}
	if e = d.Match(p); e != nil {
		t.Fatal(e)
	}
	if len(src.Resources) != 2 || src.Resources[1].Name != "unrelated" || src.Resources[1].KeyArity != 2 || src.Invariants[1].Max == nil || *src.Invariants[1].Max != "123" {
		t.Fatalf("registered metadata lost: %+v", src)
	}
}
func TestFixtureRetainsUnusedInputIdentity(t *testing.T) {
	d := fixtureDescriptor(t, "10")
	src := fixtureSource(d, "inputs", add())
	raw, e := json.Marshal(src)
	if e != nil {
		t.Fatal(e)
	}
	p, di := compiler.Compile(raw)
	if len(di) > 0 {
		t.Fatal(di)
	}
	plan, e := lower(p, d, "ag_fixture", Token{CatalogID: "fixture", LogicalVersion: "1", Epoch: 1, DescriptorDigest: d.Digest(), SchemaDigest: "fixture", DatabaseIdentity: "fixture", ServerMajor: 18})
	if e != nil {
		t.Fatal(e)
	}
	values := map[string]string{"account": "a", "delta": "1", "start": "2026-12-09T12:00:00Z", "end": "2026-12-09T13:00:00Z", "unused": "first"}
	input, _ := json.Marshal(values)
	a, e := plan.Bind(input, "tenant", "request")
	if e != nil {
		t.Fatal(e)
	}
	values["unused"] = "second"
	input, _ = json.Marshal(values)
	b, e := plan.Bind(input, "tenant", "request")
	if e != nil {
		t.Fatal(e)
	}
	if a.Fingerprint() == b.Fingerprint() {
		t.Fatal("unused input omitted from request identity")
	}
	delete(values, "unused")
	input, _ = json.Marshal(values)
	if _, e = plan.Bind(input, "tenant", "request"); e == nil {
		t.Fatal("unused declared input became optional")
	}
}
