package event

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

func TestObservationKey(t *testing.T) {
	// Synthetic page and poll calls exercise identities without installing
	// these tools or giving the runtime any extra capability.
	key := func(id, name, args, result string) string {
		return ObservationKey(ports.ToolCall{ID: id, Name: name, Arguments: json.RawMessage(args)}, result)
	}
	const args = `{"page":9007199254740993,"query":{"a":[1,2],"b":[]}}`
	const reordered = `{"query":{"b":[],"\u0061":[1, 2]}, "page":9007199254740993}`
	want := key("a", "page", args, "stable")
	if want == "" || want != key("b", "page", reordered, "stable") || want == key("a", "poll", args, "stable") || want == key("a", "page", args, "changed") {
		t.Fatal("wrong identity")
	}
	for _, other := range []string{
		strings.Replace(args, "993", "992", 1),
		strings.Replace(args, "[1,2]", "[2,1]", 1),
		strings.Replace(args, "[]", "null", 1),
		strings.Replace(args, "9007199254740993", `"9007199254740993"`, 1),
	} {
		if got := key("a", "page", other, "stable"); got == "" || got == want {
			t.Fatal("lost argument semantics")
		}
	}
	for _, bad := range []string{`{"p":1,"p":2}`, `{"p":"\ud800"}`, `[]`, `{"p":`, strings.Repeat(" ", 1<<20) + "{}"} {
		if key("a", "page", bad, "stable") != "" {
			t.Fatal("ambiguous or oversized input")
		}
	}
}
