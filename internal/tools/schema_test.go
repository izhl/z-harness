package tools

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

func TestRejectUnsupportedOrAmbiguousSchema(t *testing.T) {
	for _, raw := range []string{
		`{"type":"object","type":"string"}`, `{"type":"object","\u0074ype":"object"}`,
		`{}`, `[]`, `{"type":"number"}`, `{"type":["object"]}`,
		`{"type":"object","additionalProperties":{"type":"integer"}}`,
		`{"type":"object","additionalProperties":false,"required":["x"]}`,
		`{"type":"object","required":["x","x"]}`,
		`{"type":"object","properties":{"x":{"type":"string","format":"email"}}}`,
		`{"type":"object","properties":{"x":{"type":"string","pattern":"["}}}`,
		`{"type":"object","properties":{"x":{"type":"number","minimum":1,"maximum":0}}}`,
		`{"type":"object","properties":{"x":{"type":"integer","enum":[2.0,2]}}}`,
		`{"type":"object","properties":{"x":{"type":"number","enum":[1,"1"]}}}`,
		`{"type":"object","properties":{"x":{"type":"array","maxItems":0.1}}}`,
		`{"type":"object","properties":{"x":{"type":"array","items":{"$ref":"#"}}}}`,
		`{"type":"object","properties":{"x":{"type":"string","enum":[]}}}`,
		`{"type":"object","items":{"type":"string"}}`,
		`{"type":"object","minLength":2}`,
		`{"type":"object","minProperties":1,"maxProperties":0}`,
		`{"type":"object","maxProperties":-1}`,
		`{"type":"object","$ref":"external"}`,
	} {
		spec := example("read")
		spec.Definition.Schema = json.RawMessage(raw)
		if _, err := New([]ports.ToolSpec{spec}, allow); !errors.Is(err, ports.ErrInvalidTool) {
			t.Errorf("registered unsupported schema %s, err=%v", raw, err)
		}
	}
}

func TestOriginalArgumentsAndExactConstraints(t *testing.T) {
	s := example("read")
	s.Definition.Schema = json.RawMessage(`{
		"type":"object","additionalProperties":false,"required":["n"],"minProperties":1,"maxProperties":4,
		"properties":{
			"n":{"type":"integer","minimum":9007199254740993,"maximum":9007199254740994},
			"r":{"type":"number","enum":[0.1,0.2]},
			"b":{"type":"boolean"},"z":{"type":"null"},
			"a":{"type":"array","minItems":1,"maxItems":2,"items":{
				"type":"object","properties":{"x":{"type":"string","minLength":1,"maxLength":2,"pattern":"^字"}},
				"required":["x"],"additionalProperties":false
			}}
		}
	}`)
	s.Execute = func(_ context.Context, b json.RawMessage) (string, error) { return string(b), nil }
	r := mustRegister(t, allow, s)
	c := call("read")
	for _, raw := range []string{
		`{ "n" : 9007199254740993, "r":1e-1, "b":true, "z":null }`,
		`{"n":9007199254740994.0,"a":[{"x":"字"},{"x":"字\ud83d\ude00"}]}`,
	} {
		c.Arguments = json.RawMessage(raw)
		if got, err := r.Execute(t.Context(), "t", "s", c, false); err != nil || got != raw {
			t.Errorf("input not preserved, got %q, %v", got, err)
		}
	}
	for _, raw := range []string{
		`null`, `[]`, `{}`, `{"n":9007199254740993} {}`, `{"n":9007199254740993,}`,
		`{"n":9007199254740992}`, `{"n":9007199254740995}`, `{"n":9007199254740993.1}`,
		`{"n":9007199254740993,"x":false}`, `{"n":9007199254740993,"n":9007199254740994}`,
		`{"n":9007199254740993,"r":0.10000000000000001}`, `{"n":1e9999999}`,
		`{"n":9007199254740993,"b":1}`, `{"n":9007199254740993,"z":"null"}`,
		`{"n":9007199254740993,"a":[]}`, `{"n":9007199254740993,"a":[{},{}]}`,
		`{"n":9007199254740993,"a":[{"x":"字","x":"字"}]}`, `{"n":9007199254740993,"a":[{"x":"a"}]}`,
		`{"n":9007199254740993,"a":[{"x":"字字字"}]}`, `{"n":9007199254740993,"a":[{"x":"字","y":"字"}]}`,
		`{"n":9007199254740993,"a":[{"x":"字"}],"z":null,"b":false,"r":0.1}`,
	} {
		c.Arguments = json.RawMessage(raw)
		if _, err := r.Execute(t.Context(), "t", "s", c, true); err != ports.ErrInvalidArguments {
			t.Errorf("invalid input %q got %v", raw, err)
		}
	}
}

func TestStrictJSONInAdditionalProperties(t *testing.T) {
	s, err := compileSchema([]byte(`{"type":"object"}`))
	if err != nil {
		t.Fatal(err)
	}
	if !s.valid([]byte(`{"unicode":"\\ud800","extra":true}`)) {
		t.Fatal("valid escaped text rejected")
	}
	for _, raw := range []string{
		`{"x":{"a":null,"\u0061":true}}`,
		`{"x":"\ud800"}`, `{"x":"\udc00"}`, `{"x":"\ud800\u0000"}`,
		"{\"x\":\"\xff\"}",
		`{"x":` + strings.Repeat("[", 65) + strings.Repeat("]", 65) + `}`,
	} {
		if s.valid([]byte(raw)) {
			t.Errorf("accepted ambiguous or unsafe JSON %q", raw)
		}
	}
}
