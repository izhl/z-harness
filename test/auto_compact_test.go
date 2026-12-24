package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

func TestAutoCompactSources(t *testing.T) {
	for _, mode := range []string{"full", "manual", "denied", "excerpt", "byte_limit", "token_limit", "unknown"} {
		t.Run(mode, func(t *testing.T) {
			model := &contextModel{respond: func(n int, r ports.ModelRequest) (ports.ModelResponse, error) {
				if n <= 2 {
					a := callContext("lookup", "{}")
					if n == 1 {
						a.ToolCalls = append(a.ToolCalls, ports.ToolCall{ID: "pair", Name: "lookup", Arguments: json.RawMessage("{}")})
					}
					return a, nil
				}
				return contextDone(), nil
			}}
			cfg := contextSetup(t, model)
			cfg.Context.AutoCompactTokens = 2400
			cfg.MaxToolResultBytes = 2400
			source := strings.Repeat("多字节记录\n", 300) + "未决事项：羽毛-19\n" + strings.Repeat("文", 1500)
			cfg.Tools[0].Execute = func(context.Context, json.RawMessage) (string, error) { return source, nil }
			revoked := false
			cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
				if a.Limit != len(source) || a.SourceSeq == 0 {
					t.Error("wrong root range")
				}
				if revoked || mode == "denied" && a.Operation == "summarize" && a.ToolCallID == "pair" {
					return ports.ErrDenied
				}
				return nil
			}
			switch mode {
			case "excerpt":
				cfg.Context.ExcerptBytes = 1300
			case "byte_limit":
				cfg.Window.MaxBytes = 4000
			case "token_limit":
				cfg.Window = ports.Window{Tokens: 5000, ByteUpperBound: true}
			case "unknown":
				cfg.TokenBudget = 100000
			}
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			if mode == "unknown" || mode == "byte_limit" || mode == "token_limit" {
				_, err := h.Inject(t.Context(), "a", ports.InboxEntry{Text: "inspect"})
				if mode == "unknown" {
					if !errors.Is(err, ports.ErrWindowUnknown) || len(model.requests) != 0 {
						t.Fatal("heuristic accepted as budget", err)
					}
				} else if !errors.Is(err, ports.ErrModelTooLarge) || len(model.requests) != 1 {
					t.Fatal("split recent batch", err, len(model.requests))
				}
				return
			}
			input(t, h, "a")
			v := replay(t, rt)
			m := model.requests[2].Messages
			if len(m) != 6 || len(m[1].ToolCalls) != 2 || (v.Context.Version != 0) != (mode == "excerpt") || v.Context.Auto == nil || len(model.requests) != 3 {
				t.Fatal("lost group or history")
			}
			for _, i := range []int{2, 3} {
				if m[i].ToolCallID != m[1].ToolCalls[i-2].ID || !utf8.ValidString(m[i].Content) || strings.Contains(v.Messages[i].Content, "羽毛") || strings.Contains(m[i].Content, "羽毛") != (mode != "denied") {
					t.Fatal("lost clipped evidence or partial authorization")
				}
			}
			if mode == "manual" {
				editor := h.(api.ContextEditor)
				if _, err := editor.EditContext(t.Context(), ports.ContextEdit{ExpectedSeq: v.LastSeq, Reference: v.Context.References[2], Summary: "host summary"}); err != nil {
					t.Fatal(err)
				}
				input(t, h, "b")
				if !strings.HasPrefix(model.requests[3].Messages[2].Content, "host summary") {
					t.Fatal("overrode manual summary")
				}
				v = replay(t, rt)
				if _, err := editor.EditContext(t.Context(), ports.ContextEdit{ExpectedSeq: v.LastSeq, BaseVersion: v.Context.Version, RevertsSeq: v.Context.LastEdit}); err != nil {
					t.Fatal(err)
				}
				input(t, h, "c")
				if model.requests[4].Messages[2].Content != v.Messages[2].Content {
					t.Fatal("overrode compensating edit")
				}
			}
			if mode == "full" {
				revoked = true
				if _, err := rt.Replay(t.Context(), session.TenantID, session.SessionID); !errors.Is(err, ports.ErrDenied) {
					t.Fatal("revocation ignored", err)
				}
			}
		})
	}
}
