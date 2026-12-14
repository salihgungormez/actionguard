// Package expr implements a closed, pure, typed scalar expression language.
package expr

import (
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type Type string

const (
	ID      Type = "id"
	Int     Type = "int64"
	Bool    Type = "bool"
	Instant Type = "instant"
)
const MaxDepth = 16
const MaxNodes = 512

// Source is syntax, not a validated expression. Pointers distinguish absent
// payloads from empty strings; irrelevant payloads must be rejected.
type Source struct {
	Op    string   `json:"op"`
	Type  Type     `json:"type,omitempty"`
	Value *string  `json:"value,omitempty"`
	Name  *string  `json:"name,omitempty"`
	Args  []Source `json:"args,omitempty"`
}

type Node struct {
	Op    string `json:"op"`
	Type  Type   `json:"type"`
	Value string `json:"value,omitempty"`
	Name  string `json:"name,omitempty"`
	Args  []Node `json:"args,omitempty"`
}

// Value always carries a normalized scalar representation.
type Value struct {
	Type Type
	Text string
}

var nameRE = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)
var idRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)
var intRE = regexp.MustCompile(`^(0|-[1-9][0-9]*|[1-9][0-9]*)$`)
var instantRE = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?(Z|[+-][0-9]{2}:[0-9]{2})$`)

func ValidName(s string) bool { return nameRE.MatchString(s) }
func ValidType(t Type) bool   { return t == ID || t == Int || t == Bool || t == Instant }

func Scalar(t Type, s string) (Value, error) {
	if len(s) > 128 {
		return Value{}, fmt.Errorf("scalar exceeds 128 bytes")
	}
	switch t {
	case ID:
		if !idRE.MatchString(s) {
			return Value{}, fmt.Errorf("id must be 1..128 ASCII identifier bytes")
		}
	case Int:
		if !intRE.MatchString(s) {
			return Value{}, fmt.Errorf("int64 requires canonical decimal string")
		}
		if _, e := strconv.ParseInt(s, 10, 64); e != nil {
			return Value{}, fmt.Errorf("int64 overflow")
		}
	case Bool:
		if s != "true" && s != "false" {
			return Value{}, fmt.Errorf("bool requires true or false string")
		}
	case Instant:
		if !instantRE.MatchString(s) {
			return Value{}, fmt.Errorf("instant requires finite RFC3339 with at most microsecond precision")
		}
		// time.Parse permits timezone offsets outside RFC3339's hour/minute bounds.
		if !strings.HasSuffix(s, "Z") {
			off := s[len(s)-5:]
			h, _ := strconv.Atoi(off[:2])
			m, _ := strconv.Atoi(off[3:])
			if h > 23 || m > 59 {
				return Value{}, fmt.Errorf("invalid timezone offset")
			}
		}
		x, e := time.Parse(time.RFC3339Nano, s)
		if e != nil || x.UTC().Year() < 1 || x.UTC().Year() > 9999 {
			return Value{}, fmt.Errorf("invalid finite instant")
		}
		s = x.UTC().Format(time.RFC3339Nano)
	default:
		return Value{}, fmt.Errorf("unsupported scalar type %q", t)
	}
	return Value{t, s}, nil
}

// Analyze validates a source expression with a declared parameter environment.
// Context has exactly one trusted field: tenant of type id.
func Analyze(s Source, params map[string]Type) (Node, error) {
	n := 0
	return analyze(s, params, 0, &n)
}
func analyze(s Source, params map[string]Type, depth int, count *int) (Node, error) {
	*count = *count + 1
	if depth > MaxDepth || *count > MaxNodes {
		return Node{}, fmt.Errorf("expression exceeds depth or node limit")
	}
	n := Node{Op: s.Op}
	switch s.Op {
	case "literal":
		if s.Value == nil || s.Name != nil || s.Args != nil {
			return n, fmt.Errorf("literal requires only type and value")
		}
		v, e := Scalar(s.Type, *s.Value)
		if e != nil {
			return n, e
		}
		n.Type = v.Type
		n.Value = v.Text
		return n, nil
	case "param", "context":
		if s.Name == nil || s.Type != "" || s.Value != nil || s.Args != nil {
			return n, fmt.Errorf("reference requires only name")
		}
		n.Name = *s.Name
		if s.Op == "context" {
			if n.Name != "tenant" {
				return n, fmt.Errorf("unsupported context field")
			}
			n.Type = ID
		} else {
			if !ValidName(n.Name) {
				return n, fmt.Errorf("invalid parameter reference name")
			}
			var ok bool
			n.Type, ok = params[n.Name]
			if !ok {
				return n, fmt.Errorf("undeclared parameter %q", n.Name)
			}
			if !ValidType(n.Type) {
				return n, fmt.Errorf("unsupported parameter type %q", n.Type)
			}
		}
		return n, nil
	case "add", "sub", "eq", "lt", "le", "and", "or", "not":
		if s.Type != "" || s.Value != nil || s.Name != nil {
			return n, fmt.Errorf("operator allows only args")
		}
	default:
		return n, fmt.Errorf("unsupported expression %q", s.Op)
	}
	arity := 2
	if s.Op == "not" {
		arity = 1
	}
	if len(s.Args) != arity {
		return n, fmt.Errorf("%s requires %d args", s.Op, arity)
	}
	for _, a := range s.Args {
		x, e := analyze(a, params, depth+1, count)
		if e != nil {
			return n, e
		}
		n.Args = append(n.Args, x)
	}
	a := n.Args[0].Type
	b := a
	if arity == 2 {
		b = n.Args[1].Type
	}
	switch s.Op {
	case "add", "sub":
		if a != Int || b != Int {
			return n, fmt.Errorf("arithmetic requires int64")
		}
		n.Type = Int
	case "and", "or", "not":
		if a != Bool || b != Bool {
			return n, fmt.Errorf("boolean operator requires bool")
		}
		n.Type = Bool
	case "eq":
		if a != b {
			return n, fmt.Errorf("equality requires identical types")
		}
		n.Type = Bool
	case "lt", "le":
		if a != b || (a != Int && a != Instant) {
			return n, fmt.Errorf("ordering requires matching int64 or instant")
		}
		n.Type = Bool
	}
	// Validate constant evaluation but retain operation order in the canonical IR.
	if constant(n) {
		if _, e := Eval(n, nil, ""); e != nil {
			return n, e
		}
	}
	return n, nil
}
func constant(n Node) bool {
	count := 0
	return constantWithin(n, 0, &count)
}
func constantWithin(n Node, depth int, count *int) bool {
	*count = *count + 1
	if depth > MaxDepth || *count > MaxNodes || !ValidType(n.Type) {
		return false
	}
	if n.Op == "param" || n.Op == "context" {
		return false
	}
	if n.Op == "literal" {
		_, err := Scalar(n.Type, n.Value)
		return err == nil && n.Name == "" && len(n.Args) == 0
	}
	switch n.Op {
	case "add", "sub", "eq", "lt", "le", "and", "or":
		if len(n.Args) != 2 {
			return false
		}
	case "not":
		if len(n.Args) != 1 {
			return false
		}
	default:
		return false
	}
	for _, a := range n.Args {
		if !constantWithin(a, depth+1, count) {
			return false
		}
	}
	return true
}
func Constant(n Node) bool { return constant(n) }

// Eval checks public typed nodes defensively. Compiler-produced nodes already
// satisfy these checks, but exported Node values are not validation witnesses.
// Both operands are evaluated in order; boolean operators are strict.
func Eval(n Node, params map[string]Value, tenant string) (Value, error) {
	count := 0
	return eval(n, params, tenant, 0, &count)
}

func eval(n Node, params map[string]Value, tenant string, depth int, count *int) (Value, error) {
	*count = *count + 1
	if depth > MaxDepth || *count > MaxNodes || !ValidType(n.Type) {
		return Value{}, fmt.Errorf("invalid typed expression or expression limit exceeded")
	}
	switch n.Op {
	case "literal":
		if n.Name != "" || len(n.Args) != 0 {
			return Value{}, fmt.Errorf("invalid literal payload")
		}
		return Scalar(n.Type, n.Value)
	case "context":
		if n.Type != ID || n.Name != "tenant" || n.Value != "" || len(n.Args) != 0 {
			return Value{}, fmt.Errorf("invalid context node")
		}
		return Scalar(ID, tenant)
	case "param":
		if !ValidName(n.Name) || n.Value != "" || len(n.Args) != 0 {
			return Value{}, fmt.Errorf("invalid parameter node")
		}
		v, ok := params[n.Name]
		if !ok || v.Type != n.Type {
			return Value{}, fmt.Errorf("missing or mistyped parameter %q", n.Name)
		}
		return Scalar(v.Type, v.Text)
	}
	if n.Name != "" || n.Value != "" {
		return Value{}, fmt.Errorf("invalid operator payload")
	}
	arity := 2
	if n.Op == "not" {
		arity = 1
	}
	if len(n.Args) != arity {
		return Value{}, fmt.Errorf("invalid analyzed expression")
	}
	a, e := eval(n.Args[0], params, tenant, depth+1, count)
	if e != nil {
		return Value{}, e
	}
	b := a
	if arity == 2 {
		b, e = eval(n.Args[1], params, tenant, depth+1, count)
		if e != nil {
			return Value{}, e
		}
	}
	switch n.Op {
	case "add", "sub":
		if n.Type != Int || a.Type != Int || b.Type != Int {
			return Value{}, fmt.Errorf("arithmetic requires int64 nodes")
		}
	case "eq":
		if n.Type != Bool || a.Type != b.Type {
			return Value{}, fmt.Errorf("invalid equality types")
		}
	case "lt", "le":
		if n.Type != Bool || a.Type != b.Type || (a.Type != Int && a.Type != Instant) {
			return Value{}, fmt.Errorf("invalid ordering types")
		}
	case "and", "or", "not":
		if n.Type != Bool || a.Type != Bool || b.Type != Bool {
			return Value{}, fmt.Errorf("invalid boolean types")
		}
	default:
		return Value{}, fmt.Errorf("unsupported typed operator")
	}
	truth := false
	switch n.Op {
	case "add", "sub":
		x, _ := strconv.ParseInt(a.Text, 10, 64)
		y, _ := strconv.ParseInt(b.Text, 10, 64)
		if n.Op == "add" {
			if (y > 0 && x > math.MaxInt64-y) || (y < 0 && x < math.MinInt64-y) {
				return Value{}, fmt.Errorf("checked addition overflow")
			}
			return Scalar(Int, strconv.FormatInt(x+y, 10))
		}
		if (y > 0 && x < math.MinInt64+y) || (y < 0 && x > math.MaxInt64+y) {
			return Value{}, fmt.Errorf("checked subtraction overflow")
		}
		return Scalar(Int, strconv.FormatInt(x-y, 10))
	case "eq":
		truth = a == b
	case "and":
		truth = a.Text == "true" && b.Text == "true"
	case "or":
		truth = a.Text == "true" || b.Text == "true"
	case "not":
		truth = a.Text != "true"
	case "lt", "le":
		var cmp int
		if a.Type == Int {
			x, _ := strconv.ParseInt(a.Text, 10, 64)
			y, _ := strconv.ParseInt(b.Text, 10, 64)
			if x < y {
				cmp = -1
			} else if x > y {
				cmp = 1
			}
		} else {
			x, _ := time.Parse(time.RFC3339Nano, a.Text)
			y, _ := time.Parse(time.RFC3339Nano, b.Text)
			if x.Before(y) {
				cmp = -1
			} else if x.After(y) {
				cmp = 1
			}
		}
		truth = cmp < 0 || (n.Op == "le" && cmp == 0)
	default:
		return Value{}, fmt.Errorf("unsupported analyzed expression")
	}
	return Scalar(Bool, strconv.FormatBool(truth))
}
