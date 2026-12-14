package expr

import "testing"

// These exercise the public expression API independently of compiler.Program.
func TestAuditUnsupportedParameterType(t *testing.T) {
	if _, err := Analyze(Source{Op: "param", Name: ptr("x")}, map[string]Type{"x": "float64"}); err == nil {
		t.Fatal("unsupported parameter type was treated as analyzed")
	}
}

func TestAuditCyclicPublicNodeIsBounded(t *testing.T) {
	nodes := make([]Node, 1)
	nodes[0] = Node{Op: "not", Type: Bool, Args: nodes}
	if Constant(nodes[0]) {
		t.Fatal("cyclic expression reported constant")
	}
	if _, err := Eval(nodes[0], nil, "tenant"); err == nil {
		t.Fatal("cyclic expression evaluated")
	}
	if _, err := Analyze(Source{Op: "param", Name: ptr("bad/name")}, map[string]Type{"bad/name": ID}); err == nil {
		t.Fatal("invalid reference name accepted")
	}
}

func TestAuditMalformedTypedNodes(t *testing.T) {
	for _, n := range []Node{
		{Op: "add", Type: Int, Args: []Node{{Op: "literal", Type: ID, Value: "abc"}, {Op: "literal", Type: ID, Value: "def"}}},
		{Op: "context", Type: ID, Name: "untrusted_context"},
		{Op: "literal", Type: Int, Value: "1", Name: "extra_payload"},
		{Op: "eq", Type: Int, Args: []Node{{Op: "literal", Type: Int, Value: "1"}, {Op: "literal", Type: Int, Value: "1"}}},
	} {
		if _, err := Eval(n, nil, "tenant"); err == nil {
			t.Errorf("malformed public Node accepted: %+v", n)
		}
	}
}
