package agent_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/agent"
	"github.com/izhl/z-harness/internal/event"
)

func TestRepeatTakeover(t *testing.T) {
	var executed, classified atomic.Int32
	model := &streamModel{send: func(_ context.Context, n int, _ func(string) error) (ports.ModelResponse, error) {
		if n != 1 {
			return done, nil
		}
		out := ports.ModelResponse{FinishReason: "tool_calls"}
		for _, id := range []string{"a", "b", "c"} {
			out.ToolCalls = append(out.ToolCalls, ports.ToolCall{ID: id, Name: "lookup", Arguments: json.RawMessage("{}")})
		}
		return out, nil
	}}
	cfg, store := setup(t, model)
	cfg.Tools = []ports.ToolSpec{{
		Definition: ports.ToolDefinition{Name: "lookup", Schema: json.RawMessage(`{"type":"object"}`)}, Version: "1", Class: ports.ReadOnly,
		Execute: func(context.Context, json.RawMessage) (string, error) { executed.Add(1); return "stable", nil },
	}}
	cfg.Policy = func(context.Context, ports.TenantID, ports.SessionID, ports.ToolCall) error { return nil }
	cfg.RepeatReminder = func(string, string) bool { classified.Add(1); return true }
	_, h := open(t, cfg)
	if _, err := h.Inject(t.Context(), "cmd", ports.InboxEntry{Text: "inspect"}); err != nil {
		t.Fatal(err)
	}
	batches := groups(t, store)
	for _, mode := range []string{"mismatch", "mispaired", "handoff"} {
		cutAt := "tool/result-committed"
		if mode == "mismatch" {
			cutAt = "developer/message-added"
		}
		cfg.Log = cut(t, batches, cutAt, func(events []ports.SessionEvent) []ports.SessionEvent {
			switch mode {
			case "mismatch":
				for i, e := range events {
					switch e.Type {
					case "developer/message-added":
						var d event.Data
						if json.Unmarshal(e.Payload, &d) != nil || d.Feedback == nil || d.Feedback.Repeat == nil {
							t.Fatal("missing feedback")
						}
						d.Feedback.Repeat.Count = 4
						events[i] = event.New(e.Type, d)
					case "request/envelope-recorded":
						var d event.Data
						if json.Unmarshal(e.Payload, &d) != nil || d.Logical == nil || d.Logical.Feedback == nil || d.Logical.Feedback.Repeat == nil {
							t.Fatal("missing envelope")
						}
						d.Logical.Feedback.Repeat.Count = 4
						d.Digest = event.Digest(d.Logical)
						events[i] = event.New(e.Type, d)
					}
				}
			case "mispaired":
				events[0], events[1] = events[1], events[0]
			}
			return events
		})
		rt, err := agent.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close(context.Background())
		if mode != "handoff" {
			if _, err = rt.Replay(t.Context(), "t", "s"); !errors.Is(err, ports.ErrCorrupt) {
				t.Fatal(mode, err)
			}
			continue
		}
		before := view(t, rt)
		if before.LastSeq != view(t, rt).LastSeq || model.attempts != 2 {
			t.Fatal("replay advanced")
		}
		if _, err = rt.Resume(t.Context(), "t", "s"); err != nil {
			t.Fatal(err)
		}
		if view(t, rt).Status != ports.Completed || model.attempts != 3 || executed.Load() != 3 || classified.Load() != 3 {
			t.Fatal("unexpected takeover")
		}
		feedback := model.inputs[len(model.inputs)-1].Feedback
		if feedback == nil || feedback.Repeat == nil || feedback.Repeat.Count != 3 {
			t.Fatal("lost committed suffix")
		}
	}
}
