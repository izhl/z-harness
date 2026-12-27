package tools

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/izhl/z-harness/api/ports"
)

func allow(context.Context, ports.TenantID, ports.SessionID, ports.ToolCall) error {
	return nil
}

func example(name string) ports.ToolSpec {
	return ports.ToolSpec{
		Definition: ports.ToolDefinition{Name: name, Schema: json.RawMessage(`{"type":"object","additionalProperties":false}`)},
		Class:      ports.ReadOnly,
		Version:    "v1.0.0",
		Execute:    func(context.Context, json.RawMessage) (string, error) { return "done", nil },
	}
}

func mustRegister(t *testing.T, policy ports.Policy, specs ...ports.ToolSpec) *Registry {
	t.Helper()
	r, err := New(specs, policy)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func call(name string) ports.ToolCall {
	return ports.ToolCall{ID: "1", Name: name, Arguments: json.RawMessage("{}")}
}

func TestRejectBadRegistration(t *testing.T) {
	for name, mutate := range map[string]func(*ports.ToolSpec){
		"version": func(s *ports.ToolSpec) { s.Version = "" },
		"name":    func(s *ports.ToolSpec) { s.Definition.Name = "../root" },
		"handler": func(s *ports.ToolSpec) { s.Execute = nil },
		"class":   func(s *ports.ToolSpec) { s.Class = "unknown" },
		"timeout": func(s *ports.ToolSpec) { s.Timeout = -1 },
		"size":    func(s *ports.ToolSpec) { s.Definition.Schema = make([]byte, maxSchemaBytes+1) },
		"reused":  func(s *ports.ToolSpec) { s.Definition.Name = "existing" },
	} {
		t.Run(name, func(t *testing.T) {
			spec := example("example")
			mutate(&spec)
			r, err := New([]ports.ToolSpec{example("existing"), spec}, allow)
			if !errors.Is(err, ports.ErrInvalidTool) || r != nil {
				t.Fatalf("invalid registration returned %v, %v", r, err)
			}
		})
	}
}

func TestRegistryFrozenAndConservative(t *testing.T) {
	for _, effect := range []ports.EffectClass{"", ports.Idempotent, ports.NonIdempotent} {
		spec := example("write")
		spec.Class, spec.ParallelSafe = effect, true
		want := string(spec.Definition.Schema)
		r := mustRegister(t, allow, spec, example("read"))
		clear(spec.Definition.Schema)
		clear(r.Definitions()[0].Schema)
		got, err := r.Check(t.Context(), "t", "s", call("write"))
		if err != nil || !got.Exclusive || got.ParallelSafe || !got.RequiresApproval || got.Timeout != defaultTimeout {
			t.Fatalf("unsafe defaults %+v, %v", got, err)
		}
		if effect == "" && got.Class != ports.NonIdempotent {
			t.Fatal("empty effect class must default to non-idempotent")
		}
		clear(got.Definition.Schema)
		if defs := r.Definitions(); string(defs[0].Schema) != want || defs[1].Name != "read" {
			t.Fatal("tool definitions were mutated")
		}
		if _, err := r.Execute(t.Context(), "t", "s", call("write"), false); err != ports.ErrApprovalRequired {
			t.Fatal("unapproved write was not blocked", err)
		}
		if got, err := r.Execute(t.Context(), "t", "s", call("write"), true); got != "done" || err != nil {
			t.Fatalf("approved call = %q, %v", got, err)
		}
	}
}

func TestDeniedNeverExecutes(t *testing.T) {
	executed := 0
	read := example("read")
	read.Execute = func(context.Context, json.RawMessage) (string, error) {
		executed++
		return "", nil
	}
	r := mustRegister(t, allow, read)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct {
		ctx     context.Context
		tenant  ports.TenantID
		session ports.SessionID
		call    ports.ToolCall
		want    error
	}{
		{ctx, "t", "s", call("read"), context.Canceled},
		{t.Context(), "t", "s", call("missing"), ports.ErrUnknownTool},
		{t.Context(), "t", "", call("read"), ports.ErrDenied},
		{t.Context(), "", "s", call("read"), ports.ErrDenied},
		{t.Context(), "t", "s", ports.ToolCall{Name: "read", Arguments: json.RawMessage("{}")}, ports.ErrInvalidArguments},
		{t.Context(), "t", "s", ports.ToolCall{Name: "read", ID: "1", Arguments: make([]byte, maxArgumentBytes+1)}, ports.ErrInvalidArguments},
	} {
		if _, err := r.Execute(tc.ctx, tc.tenant, tc.session, tc.call, true); err != tc.want {
			t.Errorf("got %v, want %v", err, tc.want)
		}
	}
	for _, policy := range []ports.Policy{
		nil,
		func(context.Context, ports.TenantID, ports.SessionID, ports.ToolCall) error { panic("sensitive") },
		func(context.Context, ports.TenantID, ports.SessionID, ports.ToolCall) error {
			return errors.New("sensitive")
		},
	} {
		r := mustRegister(t, policy, read)
		if output, err := r.Execute(t.Context(), "t", "s", call("read"), true); output != "" || err != ports.ErrDenied {
			t.Errorf("policy failed open, got %q, %v", output, err)
		}
	}
	if executed != 0 {
		t.Fatalf("dispatched %d prohibited calls", executed)
	}
}

func TestCancelAtToolEntry(t *testing.T) {
	spec := example("read")
	spec.Execute = func(context.Context, json.RawMessage) (string, error) {
		t.Fatal("entered after cancellation")
		return "", nil
	}
	r := mustRegister(t, allow, spec)
	for _, invocation := range []*Invocation{nil, {}} {
		ctx, cancel := context.WithCancel(t.Context())
		guard := func(context.Context) error {
			cancel()
			return nil
		}
		_, err := r.ExecuteWithKey(ctx, "t", "s", call("read"), false, "", guard, invocation)
		cancel()
		if !errors.Is(err, context.Canceled) || invocation != nil && invocation.Entered {
			t.Fatal("lost pre-entry cancellation", err)
		}
	}
}

func TestRevalidateAndFilterSnapshots(t *testing.T) {
	permit := true
	c := call("read")
	policy := func(_ context.Context, tenant ports.TenantID, session ports.SessionID, in ports.ToolCall) error {
		if tenant != "t" || session != "s" || !permit {
			return errors.New("sensitive")
		}
		clear(in.Arguments)
		return nil
	}
	spec := example("read")
	spec.Execute = func(_ context.Context, raw json.RawMessage) (string, error) {
		if string(raw) != "{}" {
			t.Error("policy altered tool arguments")
		}
		clear(raw)
		return "sensitive", nil
	}
	spec.FilterOutput = func(_ context.Context, tenant ports.TenantID, session ports.SessionID, in ports.ToolCall, content string) (string, error) {
		if tenant != "t" || session != "s" || string(in.Arguments) != "{}" || content != "sensitive" {
			t.Error("invalid filter input")
		}
		clear(in.Arguments)
		return "redacted", nil
	}
	r := mustRegister(t, policy, spec)
	if _, err := r.Check(t.Context(), "t", "s", c); err != nil {
		t.Fatal(err)
	}
	permit = false
	if _, err := r.Execute(t.Context(), "t", "s", c, true); err != ports.ErrDenied {
		t.Fatalf("stale grant reused after preflight, got %v", err)
	}
	permit = true
	out, err := r.Execute(t.Context(), "t", "s", c, false)
	if err != nil || out != "redacted" || string(c.Arguments) != "{}" {
		t.Fatalf("filtered output = %q, %v, mutated arguments %q", out, err, c.Arguments)
	}
}

func TestCallbackFailuresSuppressOutput(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func(context.Context) (string, error)
		want error
	}{
		{"error", func(context.Context) (string, error) { return "secret", errors.New("secret") }, ports.ErrToolFailed},
		{"panic", func(context.Context) (string, error) { panic("secret") }, ports.ErrToolFailed},
		{"encoding", func(context.Context) (string, error) { return "\xff", nil }, ports.ErrToolFailed},
		{"large", func(context.Context) (string, error) { return strings.Repeat("s", maxOutputBytes+1), nil }, ports.ErrOutputLimit},
		{"expired", func(ctx context.Context) (string, error) { <-ctx.Done(); return "late", nil }, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, filter := range []bool{false, true} {
				s := example("read")
				if tc.want == context.DeadlineExceeded {
					s.Timeout = 10 * time.Millisecond
				}
				if filter {
					s.FilterOutput = func(ctx context.Context, _ ports.TenantID, _ ports.SessionID, _ ports.ToolCall, _ string) (string, error) {
						return tc.run(ctx)
					}
				} else {
					s.Execute = func(ctx context.Context, _ json.RawMessage) (string, error) { return tc.run(ctx) }
				}
				r := mustRegister(t, allow, s)
				if out, err := r.Execute(t.Context(), "t", "s", call("read"), true); out != "" || err != tc.want {
					t.Errorf("filter=%v, output bytes=%d, error=%v", filter, len(out), err)
				}
			}
		})
	}
}
