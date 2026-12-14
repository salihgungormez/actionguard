// Package resource defines typed identities and finite half-open time ranges.
package resource

import (
	"actionguard.dev/actionguard/expr"
	"encoding/json"
	"fmt"
	"time"
)

// Identity is a structured tuple, never delimiter concatenation. Resource catalog
// compatibility is a separate trusted registration obligation in a future runtime.
type Identity struct {
	Catalog        string   `json:"catalog"`
	CatalogVersion string   `json:"catalog_version"`
	Resource       string   `json:"resource"`
	Tenant         string   `json:"tenant"`
	Keys           []string `json:"keys"`
}

func (i Identity) Encode() (string, error) {
	if !expr.ValidName(i.Catalog) || !expr.ValidName(i.Resource) {
		return "", fmt.Errorf("invalid catalog or resource name")
	}
	v, e := expr.Scalar(expr.Int, i.CatalogVersion)
	if e != nil || v.Text == "0" || len(v.Text) == 0 || v.Text[0] == '-' {
		return "", fmt.Errorf("invalid catalog version")
	}
	if _, e = expr.Scalar(expr.ID, i.Tenant); e != nil {
		return "", e
	}
	if len(i.Keys) < 1 || len(i.Keys) > 4 {
		return "", fmt.Errorf("resource key arity must be 1..4")
	}
	for _, k := range i.Keys {
		if _, e = expr.Scalar(expr.ID, k); e != nil {
			return "", e
		}
	}
	b, e := json.Marshal(i)
	return string(b), e
}

type Interval struct {
	Start string `json:"start"`
	End   string `json:"end"`
}

func NewInterval(start, end string) (Interval, error) {
	a, e := expr.Scalar(expr.Instant, start)
	if e != nil {
		return Interval{}, e
	}
	b, e := expr.Scalar(expr.Instant, end)
	if e != nil {
		return Interval{}, e
	}
	x, _ := time.Parse(time.RFC3339Nano, a.Text)
	y, _ := time.Parse(time.RFC3339Nano, b.Text)
	if !x.Before(y) {
		return Interval{}, fmt.Errorf("interval must have start < end")
	}
	return Interval{a.Text, b.Text}, nil
}
