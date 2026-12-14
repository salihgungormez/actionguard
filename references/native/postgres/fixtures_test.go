package postgres

import (
	"actionguard.dev/actionguard/catalog"
	"actionguard.dev/actionguard/contract"
	"actionguard.dev/actionguard/expr"
)

func node(op, name string) expr.Source { return expr.Source{Op: op, Name: &name} }
func add() contract.Operation {
	x := node("param", "delta")
	return contract.Operation{Kind: "add_counter", Resource: "credits", Keys: []expr.Source{node("param", "account")}, Delta: &x}
}
func readCounter() contract.Operation      { o := add(); o.Kind = "read_counter"; o.Delta = nil; return o }
func readReservations() contract.Operation { o := reserve(); o.Kind = "read_reservations"; return o }
func reserve() contract.Operation {
	a, b := node("param", "start"), node("param", "end")
	return contract.Operation{Kind: "reserve_interval", Resource: "calendar", Keys: []expr.Source{node("param", "account")}, Start: &a, End: &b}
}

// fixtureSource is the shared source factory for actual PostgreSQL tests and
// database-free frontend regression checks. It never adds operations to satisfy
// the compiler, and it retains unused inputs for complete payload identity tests.
func fixtureSource(descriptor *catalog.Descriptor, name string, ops ...contract.Operation) contract.Source {
	def := descriptor.Definition()
	used := map[string]bool{}
	for _, op := range ops {
		used[op.Resource] = true
	}
	resources := []contract.Resource{}
	invariants := []contract.Invariant{}
	// A catalog may contain unrelated storage. A source contract must declare
	// exactly the resources its unchanged primitive sequence actually references.
	for _, r := range def.Resources {
		if !used[r.Name] {
			continue
		}
		resources = append(resources, contract.Resource{Name: r.Name, Kind: r.Kind, KeyArity: r.KeyArity})
		if r.Kind == "counter" {
			max := r.Max
			invariants = append(invariants, contract.Invariant{Kind: "bounded_counter", Resource: r.Name, Max: &max})
		} else {
			invariants = append(invariants, contract.Invariant{Kind: "non_overlapping", Resource: r.Name})
		}
	}
	src := contract.Source{Language: contract.Language, Name: name, Version: "1", Catalog: def.Name, CatalogVersion: def.Version, Parameters: []contract.Parameter{{Name: "account", Type: expr.ID}, {Name: "delta", Type: expr.Int}, {Name: "start", Type: expr.Instant}, {Name: "end", Type: expr.Instant}, {Name: "unused", Type: expr.ID}}, Resources: resources, Invariants: invariants, Preconditions: []expr.Source{}, Operations: ops}
	return src
}
