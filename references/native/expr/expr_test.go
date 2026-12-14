package expr

import (
	"fmt"
	"math"
	"math/big"
	"math/rand"
	"strconv"
	"testing"
	"testing/quick"
)

func ptr(s string) *string            { return &s }
func literal(t Type, s string) Source { return Source{Op: "literal", Type: t, Value: ptr(s)} }
func TestScalars(t *testing.T) {
	for _, x := range []struct {
		t Type
		s string
	}{{ID, ""}, {ID, "a/b"}, {Int, "01"}, {Int, "-0"}, {Int, "1.0"}, {Int, "1e3"}, {Int, "9223372036854775808"}, {Bool, "True"}, {Instant, "2026-01-01"}, {Instant, "2026-01-01T00:00:00.0000001Z"}, {Instant, "0000-01-01T00:00:00Z"}, {Instant, "2026-01-01T00:00:00+24:00"}, {Instant, "2026-01-01T00:00:00+03:60"}, {Instant, "2026-02-30T00:00:00Z"}, {Type("float"), "1"}} {
		if _, e := Scalar(x.t, x.s); e == nil {
			t.Errorf("accepted %s:%s", x.t, x.s)
		}
	}
	for _, x := range []struct {
		t Type
		s string
	}{{Int, "-9223372036854775808"}, {Int, "9223372036854775807"}, {Bool, "false"}, {ID, "artist:a_1"}, {Instant, "2026-01-01T01:00:00+01:00"}} {
		if _, e := Scalar(x.t, x.s); e != nil {
			t.Error(e)
		}
	}
}
func TestRejectedExpressions(t *testing.T) {
	tests := []Source{{Op: "sql"}, {Op: "literal", Type: Int}, {Op: "literal", Type: Int, Value: ptr("1"), Name: ptr("x")}, {Op: "param", Name: ptr("missing")}, {Op: "context", Name: ptr("principal")}, {Op: "add", Args: []Source{literal(Int, "1")}}, {Op: "add", Args: []Source{literal(ID, "a"), literal(ID, "b")}}, {Op: "eq", Args: []Source{literal(Int, "1"), literal(ID, "a")}}, {Op: "lt", Args: []Source{literal(ID, "a"), literal(ID, "b")}}, {Op: "and", Args: []Source{literal(Int, "1"), literal(Bool, "true")}}, {Op: "not", Value: ptr("x"), Args: []Source{literal(Bool, "true")}}}
	for _, s := range tests {
		if _, e := Analyze(s, nil); e == nil {
			t.Errorf("accepted %+v", s)
		}
	}
	n := literal(Bool, "true")
	for i := 0; i < MaxDepth+1; i++ {
		n = Source{Op: "not", Args: []Source{n}}
	}
	if _, e := Analyze(n, nil); e == nil {
		t.Fatal("depth limit not enforced")
	}
	n = literal(Bool, "true")
	for i := 0; i < 10; i++ {
		n = Source{Op: "and", Args: []Source{n, n}}
	}
	if _, e := Analyze(n, nil); e == nil {
		t.Fatal("node limit not enforced")
	}
}
func TestOperators(t *testing.T) {
	tests := []struct {
		op   string
		a, b Source
		want string
	}{{"add", literal(Int, "2"), literal(Int, "3"), "5"}, {"sub", literal(Int, "2"), literal(Int, "3"), "-1"}, {"eq", literal(Bool, "false"), literal(Bool, "false"), "true"}, {"lt", literal(Instant, "2026-01-01T00:00:00Z"), literal(Instant, "2026-01-02T00:00:00Z"), "true"}, {"le", literal(Int, "2"), literal(Int, "2"), "true"}, {"and", literal(Bool, "true"), literal(Bool, "false"), "false"}, {"or", literal(Bool, "false"), literal(Bool, "true"), "true"}}
	for _, x := range tests {
		n, e := Analyze(Source{Op: x.op, Args: []Source{x.a, x.b}}, nil)
		if e != nil {
			t.Fatal(e)
		}
		v, e := Eval(n, nil, "")
		if e != nil || v.Text != x.want {
			t.Fatal(x.op, v, e)
		}
	}
	n, e := Analyze(Source{Op: "not", Args: []Source{literal(Bool, "false")}}, nil)
	if e != nil {
		t.Fatal(e)
	}
	v, e := Eval(n, nil, "")
	if e != nil || v.Text != "true" {
		t.Fatal(v, e)
	}
	n, e = Analyze(Source{Op: "context", Name: ptr("tenant")}, nil)
	if e != nil {
		t.Fatal(e)
	}
	v, e = Eval(n, nil, "t1")
	if e != nil || v.Text != "t1" {
		t.Fatal(v, e)
	}
}
func arithmeticProperty(op string) func(int64, int64) bool {
	return func(x, y int64) bool {
		n := Node{Op: op, Type: Int, Args: []Node{{Op: "literal", Type: Int, Value: strconv.FormatInt(x, 10)}, {Op: "literal", Type: Int, Value: strconv.FormatInt(y, 10)}}}
		expected := new(big.Int)
		if op == "add" {
			expected.Add(big.NewInt(x), big.NewInt(y))
		} else {
			expected.Sub(big.NewInt(x), big.NewInt(y))
		}
		v, e := Eval(n, nil, "")
		if !expected.IsInt64() {
			return e != nil
		}
		return e == nil && v.Text == expected.String()
	}
}
func TestArithmeticProperties(t *testing.T) {
	for _, op := range []string{"add", "sub"} {
		if e := quick.Check(arithmeticProperty(op), &quick.Config{MaxCount: 5000, Rand: rand.New(rand.NewSource(2))}); e != nil {
			t.Fatal(e)
		}
	}
	for _, x := range [][2]int64{{math.MaxInt64, 1}, {math.MinInt64, -1}, {0, math.MinInt64}, {math.MinInt64, math.MinInt64}} {
		for _, op := range []string{"add", "sub"} {
			if !arithmeticProperty(op)(x[0], x[1]) {
				t.Fatal(op, x)
			}
		}
	}
	if _, e := Analyze(Source{Op: "add", Args: []Source{literal(Int, strconv.FormatInt(math.MaxInt64, 10)), literal(Int, "1")}}, nil); e == nil {
		t.Fatal("constant overflow accepted")
	}
}
func FuzzCheckedArithmetic(f *testing.F) {
	f.Add(int64(0), int64(1))
	f.Add(int64(math.MinInt64), int64(-1))
	f.Fuzz(func(t *testing.T, x, y int64) {
		for _, op := range []string{"add", "sub"} {
			if !arithmeticProperty(op)(x, y) {
				t.Fatal(fmt.Sprint(op, x, y))
			}
		}
	})
}
