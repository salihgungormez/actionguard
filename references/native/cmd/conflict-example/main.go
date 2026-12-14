// Offline analysis example. Context is illustrative trusted metadata; no database
// attestation or execution permission is implied. Run from the repository root.
package main

import (
	"fmt"
	"os"

	"actionguard.dev/actionguard/catalog"
	"actionguard.dev/actionguard/compiler"
	"actionguard.dev/actionguard/conflict"
)

func main() {
	raw, err := os.ReadFile("examples/valid/counter.json")
	check(err)
	p, diagnostics := compiler.Compile(raw)
	if len(diagnostics) > 0 {
		panic(diagnostics)
	}
	d, err := catalog.New(catalog.Definition{Name: "inkwise", ID: "inkwise", Version: "1", Resources: []catalog.Resource{{Name: "credits", ID: "credits", Kind: "counter", KeyArity: 1, Max: "1000000"}}})
	check(err)
	template, err := conflict.NewTemplate(p, d, conflict.Context{DatabaseIdentity: "123:456", Epoch: 1, SchemaDigest: catalog.Digest("example-schema", nil)})
	check(err)
	a, err := template.Bind([]byte(`{"account":"alice","amount":"1"}`), "studio", "request_a")
	check(err)
	b, err := template.Bind([]byte(`{"account":"bob","amount":"1"}`), "studio", "request_b")
	check(err)
	fmt.Println(string(conflict.Classify(a, b).Explain()))
	graph, _, err := conflict.BuildGraph([]conflict.Labeled{{ID: "a", Action: a}, {ID: "b", Action: b}}, conflict.Indexed, conflict.Limits{})
	check(err)
	fmt.Println(string(graph.Canonical()))
}
func check(err error) {
	if err != nil {
		panic(err)
	}
}
