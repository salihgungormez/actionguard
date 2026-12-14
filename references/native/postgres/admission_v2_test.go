package postgres

import (
	"bytes"
	"context"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"testing/quick"
	"time"
)

func TestAdmissionV2RetryParityAndBusinessDelegation(t *testing.T) {
	fs := token.NewFileSet()
	_, source, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("source path unavailable")
	}
	packageDir := filepath.Dir(source)
	load := func(path, name string) *ast.FuncDecl {
		b, e := os.ReadFile(filepath.Join(packageDir, path))
		if e != nil {
			t.Fatal(e)
		}
		f, e := parser.ParseFile(fs, path, b, 0)
		if e != nil {
			t.Fatal(e)
		}
		for _, d := range f.Decls {
			if n, ok := d.(*ast.FuncDecl); ok && n.Name.Name == name {
				return n
			}
		}
		t.Fatal("function absent", name)
		return nil
	}
	v1, v2 := load("execute.go", "Execute"), load("admission_v2.go", "ExecuteAdmissionV2")
	v2.Name.Name = "Execute"
	ast.Inspect(v2, func(n ast.Node) bool {
		if s, ok := n.(*ast.SelectorExpr); ok && s.Sel.Name == "attemptAdmissionV2" {
			s.Sel.Name = "attempt"
		}
		return true
	})
	var a, b bytes.Buffer
	if e := format.Node(&a, fs, v1); e != nil {
		t.Fatal(e)
	}
	if e := format.Node(&b, fs, v2); e != nil {
		t.Fatal(e)
	}
	if a.String() != b.String() {
		t.Fatal("V2 retry/deadline/outcome wrapper drifted from V1")
	}
	attempt := load("admission_v2.go", "attemptAdmissionV2")
	first, ok := attempt.Body.List[0].(*ast.IfStmt)
	if !ok {
		t.Fatal("business delegation not first")
	}
	var guard bytes.Buffer
	_ = format.Node(&guard, fs, first)
	if guard.String() != "if business {\n\treturn d.attemptBusinessV2(ctx, b)\n}" {
		t.Fatal("business delegation changed without parity coverage:", guard.String())
	}
}
func TestAdmissionV2ClosedSQL(t *testing.T) {
	s := insertFirstQuery("ag_candidate")
	if !strings.Contains(s, `"ag_candidate"."requests"`) || !strings.Contains(s, "ON CONFLICT ON CONSTRAINT requests_pkey DO NOTHING RETURNING 1") || strings.Contains(s, "DO UPDATE") {
		t.Fatal(s)
	}
	for _, p := range []string{"$1", "$2", "$3", "$4", "$5", "$6", "$7", "$8"} {
		if !strings.Contains(s, p) {
			t.Fatal("missing parameter", p)
		}
	}
}
func TestAdmissionV2InvalidRequestParity(t *testing.T) {
	d := &DB{schema: "ag_candidate"}
	prop := func(n int8, back int16) bool {
		p := RetryPolicy{MaxAttempts: int(n), Backoff: time.Duration(back) * time.Millisecond}
		a := d.Execute(context.Background(), nil, p)
		b := d.ExecuteAdmissionV2(context.Background(), nil, p)
		return a == b && a.Status == Rejected
	}
	if e := quick.Check(prop, &quick.Config{MaxCount: 1000}); e != nil {
		t.Fatal(e)
	}
}
func FuzzAdmissionV2Prevalidation(f *testing.F) {
	f.Add(4, int64(0))
	f.Add(-1, int64(-1))
	f.Fuzz(func(t *testing.T, n int, delay int64) {
		d := &DB{schema: "ag_candidate"}
		p := RetryPolicy{MaxAttempts: n, Backoff: time.Duration(delay)}
		a := d.Execute(context.Background(), nil, p)
		b := d.ExecuteAdmissionV2(context.Background(), nil, p)
		if a != b || a.Status != Rejected {
			t.Fatal(a, b)
		}
	})
}
