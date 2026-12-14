// Package contract defines source syntax and strict parsing, not semantic validity.
package contract

import (
	"actionguard.dev/actionguard/diagnostic"
	"actionguard.dev/actionguard/expr"
	"actionguard.dev/actionguard/internal/strictjson"
)

const Language = "actionguard/v1"

type Parameter struct {
	Name string    `json:"name"`
	Type expr.Type `json:"type"`
}
type Resource struct {
	Name     string `json:"name"`
	Kind     string `json:"kind"`
	KeyArity int    `json:"key_arity"`
}
type Invariant struct {
	Kind     string  `json:"kind"`
	Resource string  `json:"resource"`
	Max      *string `json:"max,omitempty"`
}
type Operation struct {
	Kind     string        `json:"kind"`
	Resource string        `json:"resource"`
	Keys     []expr.Source `json:"keys"`
	Delta    *expr.Source  `json:"delta,omitempty"`
	Start    *expr.Source  `json:"start,omitempty"`
	End      *expr.Source  `json:"end,omitempty"`
}
type Source struct {
	Language       string        `json:"language"`
	Name           string        `json:"name"`
	Version        string        `json:"version"`
	Catalog        string        `json:"catalog"`
	CatalogVersion string        `json:"catalog_version"`
	Parameters     []Parameter   `json:"parameters"`
	Resources      []Resource    `json:"resources"`
	Invariants     []Invariant   `json:"invariants"`
	Preconditions  []expr.Source `json:"preconditions,omitempty"`
	Operations     []Operation   `json:"operations"`
}

// Parse enforces the wire schema and resource limits. Semantic analysis is separate.
func Parse(data []byte) (*Source, diagnostic.List) {
	var s Source
	if err := strictjson.Decode(data, &s); err != nil {
		return nil, diagnostic.List{{Code: "parse.invalid_json", Path: "", Message: err.Error()}}
	}
	if len(s.Parameters) > 64 || len(s.Resources) > 32 || len(s.Invariants) > 32 || len(s.Operations) > 64 || len(s.Preconditions) > 32 {
		return nil, diagnostic.List{{Code: "parse.limit", Path: "", Message: "declaration count exceeds language limits"}}
	}
	return &s, nil
}
