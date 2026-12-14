package postgres

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/lib/pq"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func sourceFunctionV2(t *testing.T, file, name string) *ast.FuncDecl {
	t.Helper()
	_, source, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("source unavailable")
	}
	raw, e := os.ReadFile(filepath.Join(filepath.Dir(source), file))
	if e != nil {
		t.Fatal(e)
	}
	f, e := parser.ParseFile(token.NewFileSet(), file, raw, 0)
	if e != nil {
		t.Fatal(e)
	}
	for _, d := range f.Decls {
		if n, ok := d.(*ast.FuncDecl); ok && n.Name.Name == name {
			return n
		}
	}
	t.Fatal("function missing", name)
	return nil
}
func TestAdmissionV2ValidationErrorClassification(t *testing.T) {
	for _, code := range []string{"40001", "40P01", "55P03", "57014", "23505", "42501", "08006"} {
		t.Run(code, func(t *testing.T) {
			err := fmt.Errorf("validation query: %w", &pq.Error{Code: pq.ErrorCode(code)})
			got := validationResultV2(err, "contract_registration_mismatch")
			want := errorResult(err, false)
			if got != want || got.SQLState != code {
				t.Fatalf("SQL error disguised as mismatch: got=%+v want=%+v", got, want)
			}
			if (code == "40001" || code == "40P01") && (got.Status != Aborted || !got.AutomaticRetryEligible) {
				t.Fatal(got)
			}
		})
	}
	for _, e := range []error{context.Canceled, context.DeadlineExceeded} {
		if got := validationResultV2(fmt.Errorf("wrapped: %w", e), "schema_or_authority_mismatch"); got.Status != Canceled || got.AutomaticRetryEligible {
			t.Fatal(got)
		}
	}
	logical := validationResultV2(errors.New("registered source identity mismatch containing 40001 text"), "contract_registration_mismatch")
	if logical.Status != Infrastructure || logical.AutomaticRetryEligible || logical.SQLState != "" || logical.Code != "contract_registration_mismatch" {
		t.Fatal("semantic mismatch was retried", logical)
	}
	unknown := errorResult(errors.New("lost reply"), true)
	if unknown.Status != Unknown || unknown.AutomaticRetryEligible {
		t.Fatal(unknown)
	}
}
func TestAdmissionV2BusinessAlgorithmParity(t *testing.T) {
	original := sourceFunctionV2(t, "execute.go", "attempt")
	candidate := sourceFunctionV2(t, "business_v2.go", "attemptBusinessV2")
	original.Name.Name = "attemptBusinessV2"
	original.Type.Params.List = original.Type.Params.List[:2]
	kept := []ast.Stmt{}
	removed := 0
	for _, s := range original.Body.List {
		if c, ok := s.(*ast.IfStmt); ok {
			if n, ok := c.Cond.(*ast.UnaryExpr); ok && n.Op == token.NOT {
				if id, ok := n.X.(*ast.Ident); ok && id.Name == "business" {
					removed++
					continue
				}
			}
		}
		kept = append(kept, s)
	}
	original.Body.List = kept
	if removed != 1 {
		t.Fatal("V1 admission branch shape changed")
	}
	replaced := 0
	ast.Inspect(original, func(n ast.Node) bool {
		r, ok := n.(*ast.ReturnStmt)
		if !ok || len(r.Results) != 1 {
			return true
		}
		v, ok := r.Results[0].(*ast.CompositeLit)
		if !ok {
			return true
		}
		var code *ast.BasicLit
		for _, e := range v.Elts {
			if kv, ok := e.(*ast.KeyValueExpr); ok {
				if id, ok := kv.Key.(*ast.Ident); ok && id.Name == "Code" {
					code, _ = kv.Value.(*ast.BasicLit)
				}
			}
		}
		if code != nil && (code.Value == `"schema_or_authority_mismatch"` || code.Value == `"contract_registration_mismatch"`) {
			r.Results = []ast.Expr{&ast.CallExpr{Fun: ast.NewIdent("validationResultV2"), Args: []ast.Expr{ast.NewIdent("e"), code}}}
			replaced++
		}
		return true
	})
	if replaced != 2 {
		t.Fatal("validation-return shape changed", replaced)
	}
	var a, b bytes.Buffer
	fs := token.NewFileSet()
	if e := format.Node(&a, fs, original); e != nil {
		t.Fatal(e)
	}
	if e := format.Node(&b, fs, candidate); e != nil {
		t.Fatal(e)
	}
	if a.String() != b.String() {
		t.Fatal("candidate changed business locks/mutations/atomicity beyond reviewed validation error propagation")
	}
}
func TestAdmissionV2AttestationDominatesInsert(t *testing.T) {
	f := sourceFunctionV2(t, "admission_v2.go", "attemptAdmissionV2")
	attest, insert := -1, -1
	for i, s := range f.Body.List {
		if v, ok := s.(*ast.IfStmt); ok && v.Init != nil {
			var text bytes.Buffer
			_ = format.Node(&text, token.NewFileSet(), v.Init)
			if text.String() == "e = d.attest(ctx, tx, h, false)" {
				attest = i
				var guard bytes.Buffer
				_ = format.Node(&guard, token.NewFileSet(), v)
				if guard.String() != "if e = d.attest(ctx, tx, h, false); e != nil {\n\treturn validationResultV2(e, \"schema_or_authority_mismatch\")\n}" {
					t.Fatal("attestation no longer fail closed")
				}
			}
		}
		if a, ok := s.(*ast.AssignStmt); ok {
			var text bytes.Buffer
			_ = format.Node(&text, token.NewFileSet(), a)
			if bytes.Contains(text.Bytes(), []byte("insertFirstQuery(")) {
				insert = i
			}
		}
	}
	if attest < 0 || insert < 0 || attest >= insert {
		t.Fatal("no unconditional fail-closed authority check before DML", attest, insert)
	}
}
