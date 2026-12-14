package conflict

import (
	"actionguard.dev/actionguard/expr"
	"encoding/json"
	"errors"
	"sort"
)

type Labeled struct {
	ID     string
	Action *Action
}
type Vertex struct {
	ID         string `json:"id"`
	ActionHash string `json:"action_hash"`
}
type Edge struct {
	Left     string `json:"left"`
	Right    string `json:"right"`
	Analysis Result `json:"analysis"`
}
type graphDoc struct {
	Version  string   `json:"version"`
	Vertices []Vertex `json:"vertices"`
	Edges    []Edge   `json:"edges"`
}
type Graph struct{ canonical []byte }

func (g *Graph) Canonical() []byte {
	if g == nil {
		return nil
	}
	return append([]byte(nil), g.canonical...)
}
func (g *Graph) Edges() []Edge {
	if g == nil {
		return nil
	}
	var d graphDoc
	_ = json.Unmarshal(g.canonical, &d)
	return d.Edges
}

type Algorithm string

const (
	Reference Algorithm = "reference"
	Indexed   Algorithm = "indexed"
)

type Limits struct {
	MaxActions    int
	MaxEdges      int
	MaxCandidates int
}
type Stats struct {
	Actions        int  `json:"actions"`
	Footprints     int  `json:"footprints"`
	CandidatePairs int  `json:"candidate_pairs"`
	Edges          int  `json:"edges"`
	Fallback       bool `json:"fallback"`
}
type pair struct{ i, j int }

// Graphs are undirected logical dependency graphs; sorted endpoints are not a
// serialization order. A limit error returns no graph, never a truncated safety hint.
func BuildGraph(input []Labeled, algorithm Algorithm, limit Limits) (*Graph, Stats, error) {
	stats := Stats{Actions: len(input)}
	if limit.MaxActions == 0 {
		limit.MaxActions = 100000
	}
	if limit.MaxEdges == 0 {
		limit.MaxEdges = 1000000
	}
	if limit.MaxCandidates == 0 {
		limit.MaxCandidates = 1000000
	}
	if limit.MaxActions < 0 || limit.MaxEdges < 0 || limit.MaxCandidates < 0 || len(input) > limit.MaxActions {
		return nil, stats, errors.New("analysis action limit")
	}
	if algorithm != Reference && algorithm != Indexed {
		return nil, stats, errors.New("unknown graph algorithm")
	}
	a := append([]Labeled(nil), input...)
	sort.Slice(a, func(i, j int) bool { return a[i].ID < a[j].ID })
	doc := graphDoc{Version: Version, Vertices: []Vertex{}, Edges: []Edge{}}
	for i, x := range a {
		if _, e := expr.Scalar(expr.ID, x.ID); e != nil || x.Action == nil || x.Action.Hash() == "" || (i > 0 && a[i-1].ID == x.ID) {
			return nil, stats, errors.New("invalid/duplicate vertex identity or action")
		}
		doc.Vertices = append(doc.Vertices, Vertex{x.ID, x.Action.Hash()})
		stats.Footprints += len(x.Action.doc.Footprints)
		if i > 0 && !compatible(a[0].Action, x.Action) {
			stats.Fallback = true
		}
	}
	emit := func(i, j int) error {
		if stats.CandidatePairs >= limit.MaxCandidates {
			return errors.New("pair analysis limit; no partial graph")
		}
		r := Classify(a[i].Action, a[j].Action)
		stats.CandidatePairs++
		if !r.CanOmitEdge() {
			if len(doc.Edges) >= limit.MaxEdges {
				return errors.New("graph edge limit; no partial graph")
			}
			doc.Edges = append(doc.Edges, Edge{a[i].ID, a[j].ID, r})
		}
		return nil
	}
	if algorithm == Reference || stats.Fallback {
		for i := range a {
			for j := i + 1; j < len(a); j++ {
				if e := emit(i, j); e != nil {
					return nil, stats, e
				}
			}
		}
	} else {
		candidates := map[pair]struct{}{}
		add := func(i, j int) error {
			if i == j {
				return nil
			}
			if i > j {
				i, j = j, i
			}
			p := pair{i, j}
			if _, ok := candidates[p]; !ok {
				if len(candidates) >= limit.MaxCandidates {
					return errors.New("candidate limit; no partial graph")
				}
				candidates[p] = struct{}{}
			}
			return nil
		}
		type entry struct {
			i int
			f Footprint
		}
		buckets := map[string][]entry{}
		receipts := map[string][]int{}
		for i, x := range a {
			receipts[x.Action.receipt()] = append(receipts[x.Action.receipt()], i)
			for _, f := range x.Action.doc.Footprints {
				buckets[f.Key.Encode()] = append(buckets[f.Key.Encode()], entry{i, f})
			}
		}
		for _, indices := range receipts {
			for i, x := range indices {
				for _, y := range indices[i+1:] {
					if e := add(x, y); e != nil {
						return nil, stats, e
					}
				}
			}
		}
		for _, entries := range buckets {
			if len(entries) < 2 {
				continue
			}
			if entries[0].f.Range == nil {
				for i, x := range entries {
					for _, y := range entries[i+1:] {
						if x.f.Access != "read" || y.f.Access != "read" {
							if e := add(x.i, y.i); e != nil {
								return nil, stats, e
							}
						}
					}
				}
			} else {
				sort.Slice(entries, func(i, j int) bool {
					if entries[i].f.Range.Start != entries[j].f.Range.Start {
						return entries[i].f.Range.Start < entries[j].f.Range.Start
					}
					return entries[i].i < entries[j].i
				})
				active := []entry{}
				for _, x := range entries {
					kept := active[:0]
					for _, y := range active {
						if y.f.Range.End > x.f.Range.Start {
							kept = append(kept, y)
							if x.f.Access != "read" || y.f.Access != "read" {
								if e := add(x.i, y.i); e != nil {
									return nil, stats, e
								}
							}
						}
					}
					active = append(kept, x)
				}
			}
		}
		ordered := make([]pair, 0, len(candidates))
		for p := range candidates {
			ordered = append(ordered, p)
		}
		sort.Slice(ordered, func(i, j int) bool {
			if ordered[i].i != ordered[j].i {
				return ordered[i].i < ordered[j].i
			}
			return ordered[i].j < ordered[j].j
		})
		for _, p := range ordered {
			if e := emit(p.i, p.j); e != nil {
				return nil, stats, e
			}
		}
	}
	stats.Edges = len(doc.Edges)
	b, e := json.Marshal(doc)
	if e != nil {
		return nil, stats, e
	}
	return &Graph{b}, stats, nil
}
