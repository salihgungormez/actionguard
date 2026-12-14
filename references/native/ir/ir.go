// Package ir describes compiler output. IR is not an execution authorization or proof.
package ir

import (
	"actionguard.dev/actionguard/contract"
	"actionguard.dev/actionguard/expr"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
)

const Version = "actionguard.ir/v1"
const CompilerVersion = "0.1.1"
const HashDomain = "actionguard.contract.ir/v1\x00"

type Invariant struct {
	Kind     string `json:"kind"`
	Resource string `json:"resource"`
	Max      string `json:"max,omitempty"`
}
type Operation struct {
	Kind     string      `json:"kind"`
	Resource string      `json:"resource"`
	Keys     []expr.Node `json:"keys"`
	Delta    *expr.Node  `json:"delta,omitempty"`
	Start    *expr.Node  `json:"start,omitempty"`
	End      *expr.Node  `json:"end,omitempty"`
}

// Selector is point for counters or the overlaps predicate on [Start,End).
// An overlap read represents the predicate even when it returns zero rows.
type Selector struct {
	Kind  string     `json:"kind"`
	Start *expr.Node `json:"start,omitempty"`
	End   *expr.Node `json:"end,omitempty"`
}
type Footprint struct {
	Operation int         `json:"operation"`
	Resource  string      `json:"resource"`
	Tenant    string      `json:"tenant"`
	Keys      []expr.Node `json:"keys"`
	Access    string      `json:"access"`
	Selector  Selector    `json:"selector"`
}
type Obligation struct {
	Operation int    `json:"operation"`
	Kind      string `json:"kind"`
}
type Document struct {
	IRVersion       string               `json:"ir_version"`
	CompilerVersion string               `json:"compiler_version"`
	Language        string               `json:"language"`
	Name            string               `json:"name"`
	Version         string               `json:"version"`
	Catalog         string               `json:"catalog"`
	CatalogVersion  string               `json:"catalog_version"`
	Parameters      []contract.Parameter `json:"parameters"`
	Resources       []contract.Resource  `json:"resources"`
	Invariants      []Invariant          `json:"invariants"`
	Preconditions   []expr.Node          `json:"preconditions"`
	Operations      []Operation          `json:"operations"`
	Footprints      []Footprint          `json:"footprints"`
	Obligations     []Obligation         `json:"obligations"`
}

// Artifact holds immutable canonical bytes. Snapshot and Canonical return copies.
// Build is a low-level serialization API; only compiler.Program is an opaque
// witness of successful frontend validation. Artifacts alone are not trusted.
type Artifact struct {
	canonical []byte
	hash      string
}

// Build serializes compiler-validated, normalized documents only. It is a low-level
// construction API, NOT semantic validation. Consumers must use compiler.Compile.
func Build(d Document) (*Artifact, error) {
	b, e := json.Marshal(d)
	if e != nil {
		return nil, e
	}
	h := sha256.Sum256(append([]byte(HashDomain), b...))
	return &Artifact{canonical: b, hash: "sha256:" + hex.EncodeToString(h[:])}, nil
}
func (a *Artifact) Canonical() []byte { return append([]byte(nil), a.canonical...) }
func (a *Artifact) Hash() string      { return a.hash }
func (a *Artifact) Snapshot() Document {
	var d Document
	if e := json.Unmarshal(a.canonical, &d); e != nil {
		panic("corrupt internal IR")
	}
	return d
}
