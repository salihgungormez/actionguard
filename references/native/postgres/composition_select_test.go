package postgres

import (
	"context"
	"testing"
)

func TestCompositionClosedSelection(t *testing.T) {
	db := &DB{}
	for _, a := range []AdmissionProtocol{AdmissionV1, AdmissionV2} {
		for _, l := range []LockingProtocol{LegacyLocking, PrelockV1Locking} {
			r := db.ExecuteProtocols(context.Background(), nil, a, l, RetryPolicy{})
			if r.Status != Rejected || r.Code != "invalid_execution_request" {
				t.Fatal(a, l, r)
			}
		}
	}
	for _, x := range []struct {
		a AdmissionProtocol
		l LockingProtocol
	}{{"unknown", LegacyLocking}, {AdmissionV1, "unknown"}, {"", ""}} {
		r := db.ExecuteProtocols(context.Background(), nil, x.a, x.l, RetryPolicy{})
		if r.Code != "invalid_protocol_selection" {
			t.Fatal(x, r)
		}
	}
}
