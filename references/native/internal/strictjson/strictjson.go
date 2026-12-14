// Package strictjson rejects JSON ambiguities before decoding closed schemas.
package strictjson

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"
)

const MaxBytes = 1 << 20
const MaxDepth = 48

// Decode rejects duplicate members, nulls, invalid Unicode, excess depth, unknown
// fields and trailing values. Field names must match JSON tags exactly.
func Decode(data []byte, out any) error {
	if len(data) > MaxBytes {
		return fmt.Errorf("document exceeds %d bytes", MaxBytes)
	}
	if !utf8.Valid(data) {
		return fmt.Errorf("invalid UTF-8")
	}
	if err := unicodeEscapes(data); err != nil {
		return err
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	if err := walk(d, 0); err != nil {
		return err
	}
	if _, err := d.Token(); err != io.EOF {
		return fmt.Errorf("trailing JSON value")
	}
	// encoding/json matches field names case-insensitively. Decode into a
	// generic value first and round-trip exact object field checks in checkKeys.
	var v any
	if err := json.Unmarshal(data, &v); err != nil {
		return err
	}
	if err := checkKeys(v, out); err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	return dec.Decode(out)
}

func walk(d *json.Decoder, depth int) error {
	if depth > MaxDepth {
		return fmt.Errorf("JSON nesting exceeds %d", MaxDepth)
	}
	t, err := d.Token()
	if err != nil {
		return err
	}
	if t == nil {
		return fmt.Errorf("null is unsupported")
	}
	switch x := t.(type) {
	case json.Delim:
		switch x {
		case '{':
			seen := map[string]bool{}
			for d.More() {
				k, e := d.Token()
				if e != nil {
					return e
				}
				s, ok := k.(string)
				if !ok {
					return fmt.Errorf("object key required")
				}
				if seen[s] {
					return fmt.Errorf("duplicate member %q", s)
				}
				seen[s] = true
				if e = walk(d, depth+1); e != nil {
					return e
				}
			}
		case '[':
			for d.More() {
				if e := walk(d, depth+1); e != nil {
					return e
				}
			}
		default:
			return fmt.Errorf("unexpected delimiter")
		}
		_, err = d.Token()
		return err
	}
	return nil
}

// Go's JSON decoder replaces unpaired surrogate escapes. Reject them instead.
func unicodeEscapes(b []byte) error {
	inside := false
	for i := 0; i < len(b); i++ {
		if b[i] == '"' {
			inside = !inside
			continue
		}
		if !inside || b[i] != '\\' {
			continue
		}
		i++
		if i >= len(b) {
			break
		}
		if b[i] != 'u' {
			continue
		}
		if i+4 >= len(b) {
			return fmt.Errorf("incomplete Unicode escape")
		}
		var n uint16
		for j := 1; j <= 4; j++ {
			c := b[i+j]
			var h byte
			switch {
			case c >= '0' && c <= '9':
				h = c - '0'
			case c >= 'a' && c <= 'f':
				h = c - 'a' + 10
			case c >= 'A' && c <= 'F':
				h = c - 'A' + 10
			default:
				return fmt.Errorf("invalid Unicode escape")
			}
			n = n*16 + uint16(h)
		}
		i += 4
		if n >= 0xDC00 && n <= 0xDFFF {
			return fmt.Errorf("unpaired Unicode surrogate")
		}
		if n >= 0xD800 && n <= 0xDBFF {
			if i+6 >= len(b) || b[i+1] != '\\' || b[i+2] != 'u' {
				return fmt.Errorf("unpaired Unicode surrogate")
			}
			var low uint16
			for j := 3; j <= 6; j++ {
				c := b[i+j]
				p := strings.IndexByte("0123456789abcdef", byte(strings.ToLower(string(c))[0]))
				if p < 0 {
					return fmt.Errorf("invalid Unicode escape")
				}
				low = low*16 + uint16(p)
			}
			if low < 0xDC00 || low > 0xDFFF {
				return fmt.Errorf("unpaired Unicode surrogate")
			}
			i += 6
		}
	}
	return nil
}
