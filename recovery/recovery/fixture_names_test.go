package recovery

import (
	"actionguard.dev/actionguard/catalog"
	"fmt"
	"testing"
)

// Fixture-only naming: native Bootstrap requires this exact stable identity
// relation before beginning any transaction. Runtime role is a separate identity.
func recoveryFixtureNames(pid int) (id, schema, role string) {
	id = fmt.Sprintf("rec_%d", pid)
	return id, "ag_" + id, id + "_rt"
}
func TestRecoveryFixtureNamespace(t *testing.T) {
	for _, pid := range []int{1, 12345, 2147483647} {
		id, schema, role := recoveryFixtureNames(pid)
		if schema != "ag_"+id || schema == id || role == schema || !catalog.Identifier(id) || !catalog.Identifier(schema) || !catalog.Identifier(role) {
			t.Fatal("native stable catalog/schema identity mismatch", id, schema, role)
		}
	}
}
