package postgres

import (
	"fmt"
	"testing"
)

// Independent expected-outcome check: deliberately stricter than mere invariant
// preservation or one successful call. No timeout/exhaustion is a healthy result.
func prelockHealthyOverlap(results []Result) error {
	commits, rejections := 0, 0
	if len(results) != 16 {
		return fmt.Errorf("expected 16 calls, got %d", len(results))
	}
	for _, r := range results {
		if r.AdmissionAttempts < 1 || r.BusinessAttempts < 1 || r.AdmissionAttempts > 20 || r.BusinessAttempts > 20 {
			return fmt.Errorf("retry budget")
		}
		switch r.Status {
		case Committed:
			commits++
		case Rejected:
			if r.SQLState != "23P01" || r.Code != "reservation_conflict" {
				return fmt.Errorf("wrong rejection: %+v", r)
			}
			rejections++
		default:
			return fmt.Errorf("unhealthy outcome: %+v", r)
		}
	}
	if commits != 1 || rejections != 15 {
		return fmt.Errorf("committed=%d rejected=%d", commits, rejections)
	}
	return nil
}
func TestPrelockStrictAccounting(t *testing.T) {
	good := make([]Result, 16)
	good[0] = Result{Status: Committed, AdmissionAttempts: 1, BusinessAttempts: 1}
	for i := 1; i < 16; i++ {
		good[i] = Result{Status: Rejected, SQLState: "23P01", Code: "reservation_conflict", AdmissionAttempts: 1, BusinessAttempts: 1}
	}
	if e := prelockHealthyOverlap(good); e != nil {
		t.Fatal(e)
	}
	for _, status := range []Status{Infrastructure, Canceled, Unknown, Exhausted, Aborted, Replayed, Committed} {
		bad := append([]Result{}, good...)
		bad[1].Status = status
		if prelockHealthyOverlap(bad) == nil {
			t.Fatal("accepted unhealthy campaign", status)
		}
	}
	good[1].SQLState = "40001"
	if prelockHealthyOverlap(good) == nil {
		t.Fatal("serialization failure disguised as rejection")
	}
}
