// Package diagnostic defines stable, ordered compiler diagnostics.
package diagnostic

import "strings"

// Diagnostic uses a JSON Pointer path. Messages are explanatory, not API keys.
type Diagnostic struct {
	Code    string `json:"code"`
	Path    string `json:"path"`
	Message string `json:"message"`
}

type List []Diagnostic

// Segment escapes one JSON Pointer member segment, not an entire path.
func Segment(s string) string {
	return strings.ReplaceAll(strings.ReplaceAll(s, "~", "~0"), "/", "~1")
}

func (d *List) Add(code, path, message string) { *d = append(*d, Diagnostic{code, path, message}) }
