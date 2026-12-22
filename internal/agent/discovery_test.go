package agent_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

func TestDiscoveryAndResultReference(t *testing.T) {
	ctx := t.Context()
	m := &streamModel{send: func(_ context.Context, n int, delta func(string) error) (ports.ModelResponse, error) {
		if n == 1 {
			calls := []ports.ToolCall{{ID: "a", Name: "hidden", Arguments: json.RawMessage("{}")}, {ID: "b", Name: "shown", Arguments: json.RawMessage("{}")}}
			return ports.ModelResponse{FinishReason: "tool_calls", ToolCalls: calls}, nil
		}
		return done, delta("ok")
	}}
	cfg, store := setup(t, m)
	cfg.MaxToolResultBytes = 5
	cfg.Discover = func(context.Context, ports.TenantID, ports.SessionID, int, []ports.ToolDefinition) ([]string, error) {
		return []string{"shown"}, nil
	}
	cfg.Policy = func(context.Context, ports.TenantID, ports.SessionID, ports.ToolCall) error { return nil }
	var runs []string
	for _, name := range []string{"shown", "hidden"} {
		cfg.Tools = append(cfg.Tools, ports.ToolSpec{
			Definition: ports.ToolDefinition{Name: name, Schema: json.RawMessage(`{"type":"object"}`)}, Version: "2", Class: ports.ReadOnly,
			Execute: func(context.Context, json.RawMessage) (string, error) {
				runs = append(runs, name)
				return "unsafe-private", nil
			},
			FilterOutput: func(context.Context, ports.TenantID, ports.SessionID, ports.ToolCall, string) (string, error) {
				return "清理后的文本", nil
			},
		})
	}
	rt, h := open(t, cfg)
	if _, err := h.Inject(ctx, "q", ports.InboxEntry{Text: "input"}); err != nil {
		t.Fatal(err)
	}
	v := view(t, rt)
	if len(runs) != 1 || runs[0] != "shown" || v.Messages[2].Content != "denied" {
		t.Fatal(runs, v)
	}
	ref := event.Hash([]byte("清理后的文本"))
	if v.Messages[3].Content != "清… ["+ref+"]" || len(m.inputs[0].Tools) != 1 || m.inputs[0].Tools[0].Name != "shown" {
		t.Fatal(v)
	}
	var found, version bool
	for _, batch := range groups(t, store) {
		for _, e := range batch.Events {
			if strings.Contains(string(e.Payload), "unsafe-private") {
				t.Fatal("unfiltered result")
			}
			var data event.Data
			if err := json.Unmarshal(e.Payload, &data); err != nil {
				t.Fatal(err)
			}
			if data.FullResult != "" && event.Hash([]byte(data.FullResult)) == ref {
				found = true
			}
			if e.Type == "request/envelope-recorded" && len(data.ToolVersions) == 1 && data.ToolVersions["shown"] == "2" {
				version = true
			}
		}
	}
	if !found || !version {
		t.Fatal(found, version)
	}
}
