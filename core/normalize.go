package core

import (
	"actionguard.dev/actionguard/compiler"
	"actionguard.dev/actionguard/expr"
	"actionguard.dev/experimental-core/internal/wirejson"
	"encoding/json"
)

// Normalize only already-supported scalar encodings, never business semantics.
// This prevents equivalent timestamp spellings sharing a native fingerprint
// from becoming conflicting file intention records.
func normalizedInputs(p *compiler.Program, input []byte) ([]byte, error) {
	if p == nil {
		return nil, ErrInvalid
	}
	var raw map[string]string
	if wirejson.Decode(input, &raw) != nil {
		return nil, ErrInvalid
	}
	doc := p.IR()
	if len(raw) != len(doc.Parameters) {
		return nil, ErrInvalid
	}
	out := map[string]string{}
	for _, x := range doc.Parameters {
		s, ok := raw[x.Name]
		if !ok {
			return nil, ErrInvalid
		}
		v, e := expr.Scalar(x.Type, s)
		if e != nil {
			return nil, ErrInvalid
		}
		out[x.Name] = v.Text
	}
	return json.Marshal(out)
}
