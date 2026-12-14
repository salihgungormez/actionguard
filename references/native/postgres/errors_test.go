package postgres

import (
	"context"
	"database/sql"
	"errors"
	"github.com/lib/pq"
	"io"
	"testing"
)

func TestErrorKnowledge(t *testing.T) {
	for _, e := range []error{io.EOF, context.Canceled, context.DeadlineExceeded, sql.ErrTxDone, errors.New("socket lost"), &pq.Error{Code: "57P01"}} {
		if r := errorResult(e, true); r.Status != Unknown {
			t.Fatalf("%v => %+v", e, r)
		}
	}
	for _, code := range []string{"40001", "40P01"} {
		for _, commit := range []bool{true, false} {
			if r := errorResult(&pq.Error{Code: pq.ErrorCode(code)}, commit); r.Status != Aborted {
				t.Fatal(r)
			}
		}
	}
	for _, code := range []string{"23514", "23505", "22003", "42P01"} {
		if r := errorResult(&pq.Error{Code: pq.ErrorCode(code)}, false); r.Status != Infrastructure {
			t.Fatal(r)
		}
	}
	if errorResult(context.Canceled, false).Status != Canceled {
		t.Fatal("precommit cancellation")
	}
}
func TestCatalogConfigClosed(t *testing.T) {
	for _, b := range []string{`{"name":"inkwise","name":"other"}`, `{"sql":"DROP"}`, `null`} {
		if _, e := DecodeCatalog([]byte(b)); e == nil {
			t.Fatal("accepted ambiguous configuration")
		}
	}
}
func TestGeneratedConstraintIdentity(t *testing.T) {
	a := resourceDDL("ag_test", testPlan(t, "counter").descriptor.Definition().Resources[0], "public")
	if !contains(a, `"r_credits_pk"`) || !contains(a, `"r_credits_bounds"`) {
		t.Fatal(a)
	}
}
func contains(a, b string) bool {
	for i := 0; i+len(b) <= len(a); i++ {
		if a[i:i+len(b)] == b {
			return true
		}
	}
	return false
}

func TestKnownNonRetryableAborts(t *testing.T) {
	for _, code := range []string{"55P03", "57014", "25P02"} {
		r := errorResult(&pq.Error{Code: pq.ErrorCode(code)}, false)
		if r.Status != Aborted || r.AutomaticRetryEligible {
			t.Fatalf("known non-commit %s classified %+v", code, r)
		}
	}
}
