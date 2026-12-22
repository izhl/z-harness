package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

type contextModel struct {
	requests []ports.ModelRequest
	respond  func(int, ports.ModelRequest) (ports.ModelResponse, error)
}

func (m *contextModel) Prepare(_ context.Context, r ports.ModelRequest) (json.RawMessage, error) {
	return json.Marshal(r)
}
func (m *contextModel) Send(_ context.Context, b json.RawMessage, start func() error) (ports.ModelResponse, error) {
	var r ports.ModelRequest
	if err := json.Unmarshal(b, &r); err != nil {
		return ports.ModelResponse{}, err
	}
	m.requests = append(m.requests, r)
	if err := start(); err != nil {
		return ports.ModelResponse{}, err
	}
	if m.respond != nil {
		return m.respond(len(m.requests), r)
	}
	if len(m.requests) == 1 {
		return callContext("lookup", "{}"), nil
	}
	return contextDone(), nil
}
func callContext(name, args string) ports.ModelResponse {
	return ports.ModelResponse{FinishReason: "tool_calls", ToolCalls: []ports.ToolCall{{ID: "reused", Name: name, Arguments: json.RawMessage(args)}}}
}
func contextDone() ports.ModelResponse {
	return ports.ModelResponse{FinishReason: "stop", Content: "done"}
}
func contextSetup(t *testing.T, m *contextModel) api.Options {
	cfg := options(t)
	cfg.Offline = false
	cfg.Model = m
	cfg.Policy = func(context.Context, ports.TenantID, ports.SessionID, ports.ToolCall) error { return nil }
	cfg.AuthorizeContext = func(context.Context, ports.ContextAccess) error { return nil }
	cfg.Tools = []ports.ToolSpec{{Definition: ports.ToolDefinition{Name: "lookup", Schema: json.RawMessage(`{"type":"object","properties":{},"additionalProperties":false}`)}, Class: ports.ReadOnly, Version: "1", Execute: func(context.Context, json.RawMessage) (string, error) { return strings.Repeat("测", 2000), nil }}}
	return cfg
}
func input(t *testing.T, h api.AgentHandle, id string) {
	t.Helper()
	if v, err := h.Inject(t.Context(), ports.CommandID(id), ports.InboxEntry{Text: "原始约束" + id}); err != nil || v.Status != ports.Completed {
		t.Fatal(v, err)
	}
}
func TestContextCompaction(t *testing.T) {
	m := &contextModel{}
	cfg := contextSetup(t, m)
	cfg.Context.ExcerptBytes = 128
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	input(t, h, "1")
	input(t, h, "2")
	v := replay(t, rt)
	if v.Context.Version != 1 || v.Context.LastEdit == 0 || len(v.Messages[2].Content) != 6000 || len(m.requests[2].Messages[2].Content) > 260 || !strings.Contains(m.requests[2].Messages[2].Content, v.Context.References[2]) {
		t.Fatal(v.Context.Version)
	}
	if v.Context.Messages[0].Content != "原始约束1" || v.Context.Messages[4].Content != "原始约束2" {
		t.Fatal("lost constraint")
	}
	c := ports.ContextEdit{ExpectedSeq: v.LastSeq, BaseVersion: 1, RevertsSeq: v.Context.LastEdit}
	if _, err := h.(api.ContextEditor).EditContext(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	restored := replay(t, rt)
	if restored.Context.Version != 2 || len(restored.Context.Messages[2].Content) != 6000 ||
		restored.Context.References[2] == v.Context.References[2] {
		t.Fatal("undo")
	}
	if _, err := h.(api.ContextEditor).EditContext(t.Context(), c); !errors.Is(err, ports.ErrSeqConflict) {
		t.Fatal("stale", err)
	}
	input(t, h, "3")
	if len(m.requests) != 4 || m.requests[3].Messages[2].Content != v.Messages[2].Content || replay(t, rt).Context.Version != 2 {
		t.Fatal("reverted group was shortened again")
	}
}
