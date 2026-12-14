package strictjson

import (
	"strings"
	"testing"
)

type leaf struct {
	Value string `json:"value"`
}
type tree struct {
	Children []leaf `json:"children"`
}

func TestRejectAmbiguities(t *testing.T) {
	for _, s := range []string{`{"value":"a","value":"b"}`, `{"value":"a","\u0076alue":"b"}`, `{"Value":"x"}`, `{"value":"x","sql":"x"}`, `{"value":null}`, `null`, `{} {}`, `{"value":"\ud800"}`, `{"value":"\udc00"}`, `{"value":"\ud800\u0041"}`, `{"value":"x"} true`, string([]byte{'{', '"', 'v', 'a', 'l', 'u', 'e', '"', ':', '"', 255, '"', '}'}), strings.Repeat("[", MaxDepth+2) + strings.Repeat("]", MaxDepth+2), strings.Repeat(" ", MaxBytes+1)} {
		var x leaf
		if e := Decode([]byte(s), &x); e == nil {
			t.Errorf("accepted %q", s)
		}
	}
	var x leaf
	if e := Decode([]byte(`{"value":"\ud83d\ude00"}`), &x); e != nil || x.Value != "😀" {
		t.Fatal(x, e)
	}
	var z tree
	if e := Decode([]byte(`{"children":[{"Value":"x"}]}`), &z); e == nil {
		t.Fatal("nested casing accepted")
	}
}
