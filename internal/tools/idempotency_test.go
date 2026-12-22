package tools

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

func TestUnsupportedIdempotency(t *testing.T) {
	spec := example("write")
	spec.Class = ports.NonIdempotent
	keyed := func(context.Context, string, json.RawMessage) (string, error) { return "", nil }
	lookup := func(context.Context, string) (ports.VerificationConclusion, string, error) { panic("sensitive") }
	for _, mode := range []ports.IdempotencyMode{ports.NativeKey, ports.Queryable, "unknown"} {
		spec.Idempotency = mode
		if _, err := New([]ports.ToolSpec{spec}, allow); !errors.Is(err, ports.ErrInvalidTool) {
			t.Error("missing keyed callback", err)
		}
	}
	spec.Execute, spec.ExecuteWithKey = nil, keyed
	spec.Idempotency = ports.Queryable
	if _, err := New([]ports.ToolSpec{spec}, allow); !errors.Is(err, ports.ErrInvalidTool) {
		t.Fatal("missing lookup", err)
	}
	spec.LookupOutcome = lookup
	r := mustRegister(t, allow, spec)
	if _, err := r.Execute(t.Context(), "t", "s", call("write"), true); !errors.Is(err, ports.ErrDenied) {
		t.Fatal("dispatch without key", err)
	}
	checked, err := r.Check(t.Context(), "t", "s", call("write"))
	if err != nil {
		t.Fatal(err)
	}
	if _, evidence, err := Lookup(t.Context(), checked, "key"); err != ports.ErrUnverified || evidence != "" {
		t.Fatal("query panic", err)
	}
}
