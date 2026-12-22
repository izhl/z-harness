package strictjson

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestFoldedDuplicates(t *testing.T) {
	for _, raw := range []string{
		`[{"finish_reason":"length","FINISH_REASON":"stop"}]`,
		`{"a":{"key":"a","\u212Aey":"b"}}`,
		`{"s":1,"ſ":2}`,
	} {
		if _, ok := Parse([]byte(raw)); !ok || ValidFold([]byte(raw)) {
			t.Errorf("case folding did not reject aliases in %s", raw)
		}
	}
	valid := []byte(`{"items":[{"a":1},{"A":2}],"key":9007199254740993}`)
	value, ok := Parse(valid)
	if !ok || !ValidFold(valid) || value.(map[string]any)["key"] != json.Number("9007199254740993") {
		t.Fatal("valid values or precision lost")
	}
}

func FuzzParse(f *testing.F) {
	for _, seed := range []string{`{}`, `{"a":1,"\u0061":2}`, `"\uD801\uDC00"`, `"\ud800"`, strings.Repeat("[", 65)} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		v, ok := Parse(raw)
		if ValidFold(raw) && !ok {
			t.Fatal("stricter mode accepted invalid input")
		}
		if ok {
			if _, err := json.Marshal(v); err != nil {
				t.Fatal("accepted value cannot be encoded", err)
			}
		}
	})
}
