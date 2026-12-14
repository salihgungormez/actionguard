package main

import (
	"testing"
)

func TestDriverLoggingGuard(t *testing.T) {
	t.Setenv("PQGO_DEBUG", "1")
	if validateDriverEnvironment() == nil {
		t.Fatal("protocol logging allowed")
	}
	t.Setenv("PQGO_DEBUG", "0")
	if e := validateDriverEnvironment(); e != nil {
		t.Fatal(e)
	}
}
func TestDatabaseTransportBoundary(t *testing.T) {
	t.Setenv("AG_DEV_TRUSTED_DB_NETWORK", "")
	for _, dsn := range []string{"host=/tmp port=5432 user=test dbname=actionguard_test sslmode=disable", "host=example.test user=test dbname=actionguard_test sslmode=verify-full"} {
		if e := validateDatabaseTransport(dsn); e != nil {
			t.Fatal(dsn, e)
		}
	}
	for _, mode := range []string{"disable", "prefer", "require", "verify-ca"} {
		if validateDatabaseTransport("host=example.test user=test sslmode="+mode) == nil {
			t.Fatal("unauthenticated database", mode)
		}
	}
	t.Setenv("AG_DEV_TRUSTED_DB_NETWORK", "DEDICATED_LOCAL_ONLY")
	if e := validateDatabaseTransport("host=db user=test sslmode=disable"); e != nil {
		t.Fatal(e)
	}
	if validateDatabaseTransport("host=other user=test sslmode=disable") == nil {
		t.Fatal("broad dev bypass")
	}
}
