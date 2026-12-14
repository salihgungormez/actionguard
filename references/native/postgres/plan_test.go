package postgres

import (
	"bytes"
	"encoding/json"
	"math/rand"
	"os"
	"strings"
	"testing"
	"testing/quick"

	"actionguard.dev/actionguard/catalog"
	"actionguard.dev/actionguard/compiler"
)

func testPlan(t *testing.T, which string) *Plan {
	t.Helper()
	data, e := os.ReadFile("../examples/valid/" + which + ".json")
	if e != nil {
		t.Fatal(e)
	}
	p, di := compiler.Compile(data)
	if len(di) > 0 {
		t.Fatal(di)
	}
	resources := []catalog.Resource{{Name: "credits", ID: "credits", Kind: "counter", KeyArity: 1, Max: "1000000"}}
	if which == "appointment" {
		resources = []catalog.Resource{{Name: "calendar", ID: "calendar", Kind: "reservations", KeyArity: 1}}
	}
	d, e := catalog.New(catalog.Definition{Name: "inkwise", ID: "inkwise", Version: "1", Resources: resources})
	if e != nil {
		t.Fatal(e)
	}
	out, e := lower(p, d, "ag_test", Token{CatalogID: "inkwise", LogicalVersion: "1", Epoch: 1, DescriptorDigest: d.Digest(), SchemaDigest: "test", DatabaseIdentity: "test", ServerMajor: 18})
	if e != nil {
		t.Fatal(e)
	}
	return out
}
func TestPlanIsolationAndDeterminism(t *testing.T) {
	for _, name := range []string{"counter", "appointment"} {
		p := testPlan(t, name)
		original := p.Explain()
		copy := p.Explain()
		copy[0] = '!'
		x := p.Snapshot()
		x.Statements[0].SQL = "DROP"
		if !bytes.Equal(original, p.Explain()) {
			t.Fatal("plan aliased")
		}
		q := testPlan(t, name)
		if !bytes.Equal(original, q.Explain()) || p.Hash() != q.Hash() {
			t.Fatal("nondeterminism")
		}
		var doc Explanation
		if e := json.Unmarshal(original, &doc); e != nil {
			t.Fatal(e)
		}
		for _, s := range doc.Statements {
			if !strings.Contains(s.SQL, `"ag_test"."r_`) {
				t.Fatal(s.SQL)
			}
			if !strings.Contains(s.SQL, "$1") {
				t.Fatal("unparameterized", s)
			}
		}
	}
}
func TestBindingFullIdentity(t *testing.T) {
	p := testPlan(t, "counter")
	a, e := p.Bind([]byte(`{"account":"x","amount":"1"}`), "tenant", "key")
	if e != nil {
		t.Fatal(e)
	}
	b, e := p.Bind([]byte(`{"amount":"1","account":"x"}`), "tenant", "key")
	if e != nil {
		t.Fatal(e)
	}
	if a.Fingerprint() != b.Fingerprint() {
		t.Fatal("JSON ordering affected identity")
	}
	c, e := p.Bind([]byte(`{"account":"x","amount":"2"}`), "tenant", "key")
	if e != nil {
		t.Fatal(e)
	}
	if c.Fingerprint() == a.Fingerprint() {
		t.Fatal("delta omitted from identity")
	}
	if _, e = p.Bind([]byte(`{"account":"x","amount":"1","amount":"2"}`), "tenant", "key"); e == nil {
		t.Fatal("duplicate input accepted")
	}
}
func TestRangeNormalization(t *testing.T) {
	p := testPlan(t, "appointment")
	a, e := p.Bind([]byte(`{"artist":"x","start":"2026-12-09T12:00:00Z","end":"2026-12-09T13:00:00Z"}`), "tenant", "key")
	if e != nil {
		t.Fatal(e)
	}
	b, e := p.Bind([]byte(`{"artist":"x","start":"2026-12-09T15:00:00+03:00","end":"2026-12-09T16:00:00+03:00"}`), "tenant", "key")
	if e != nil {
		t.Fatal(e)
	}
	if a.Fingerprint() != b.Fingerprint() {
		t.Fatal("normalization inconsistent")
	}
}
func TestCanonicalPlanProperty(t *testing.T) {
	p := testPlan(t, "counter")
	if e := quick.Check(func(seed uint64) bool {
		q, e := lower(p.program, p.descriptor, p.schema, p.token)
		return e == nil && bytes.Equal(p.Explain(), q.Explain())
	}, &quick.Config{MaxCount: 500, Rand: rand.New(rand.NewSource(20261209))}); e != nil {
		t.Fatal(e)
	}
}
func FuzzPlanBind(f *testing.F) {
	f.Add([]byte(`{"account":"a","amount":"1"}`), "tenant", "key")
	f.Fuzz(func(t *testing.T, b []byte, tenant, key string) {
		p := testPlan(t, "counter")
		x, e := p.Bind(b, tenant, key)
		if e == nil {
			y, e := p.Bind(b, tenant, key)
			if e != nil || x.Fingerprint() != y.Fingerprint() {
				t.Fatal("binding nondeterminism")
			}
		}
	})
}

func TestBoundRetainsCanonicalIdentity(t *testing.T) {
	p := testPlan(t, "counter")
	raw := []byte(`{"account":"a","amount":"1"}`)
	b, e := p.Bind(raw, "tenant", "key")
	if e != nil {
		t.Fatal(e)
	}
	before := append([]byte(nil), b.input...)
	raw[0] = '!'
	if !bytes.Equal(before, b.input) {
		t.Fatal("input aliases caller")
	}
	if catalog.Digest("actionguard.request/v1", b.identity) != b.Fingerprint() {
		t.Fatal("retained canonical identity mismatch")
	}
	var identity requestIdentity
	if e = json.Unmarshal(b.identity, &identity); e != nil {
		t.Fatal(e)
	}
	if len(identity.Parameters) != 2 || identity.PlanDigest != p.Hash() || identity.Tenant != "tenant" {
		t.Fatal("incomplete retained identity")
	}
}
