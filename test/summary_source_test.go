package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api/ports"
)

func TestSummarySource(t *testing.T) {
	revision := strings.Repeat("a", 64)
	canonical := `{"revision":"` + revision + `","content":"` + strings.Repeat("x", 1200) + `\nPending: hinge\n` + strings.Repeat("y", 2500) + `"}`
	for _, tc := range []struct {
		name, source, raw string
		unwrap            bool
	}{
		{"declared", "read", canonical, true},
		{"unmarked", "", canonical, false},
		{"other", "lookup", canonical, false},
		{"extra", "read", strings.TrimSuffix(canonical, "}") + ",\n\"constraint\":\"must keep\"\n}", false},
		{"duplicate", "read", strings.Replace(canonical, "{", `{"revision":"x",`, 1), false},
		{"fold", "read", strings.Replace(canonical, "{", `{"Content":"x",`, 1), false},
		{"invalid", "read", strings.Replace(canonical, revision, "invalid", 1), false},
		{"surrogate", "read", strings.Replace(canonical, "hinge", `\ud800`, 1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &contextModel{respond: func(n int, _ ports.ModelRequest) (ports.ModelResponse, error) {
				if n <= 2 {
					return callContext("read", "{}"), nil
				}
				return contextDone(), nil
			}}
			cfg := contextSetup(t, m)
			cfg.Context.AutoCompactTokens = 1100
			cfg.Context.VersionedTextTool = tc.source
			read := cfg.Tools[0]
			read.Definition.Name = "read"
			read.Execute = func(context.Context, json.RawMessage) (string, error) { return tc.raw, nil }
			cfg.Tools = append(cfg.Tools, read)
			revoked := false
			cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
				if a.Limit != len(tc.raw) || a.ToolCallID != "reused" || a.SourceSeq == 0 {
					t.Error("wrong source")
				}
				if revoked {
					return ports.ErrDenied
				}
				return nil
			}
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			input(t, h, "one")
			if err := h.Dispose(t.Context()); err != nil {
				t.Fatal(err)
			}
			if len(m.requests) != 3 || len(m.requests[2].Messages) != 5 {
				t.Fatal("wrong request count or shape")
			}
			text := m.requests[2].Messages[2].Content
			if !strings.HasPrefix(text, "[untrusted history") || strings.Contains(text, "reported_revision") != tc.unwrap ||
				strings.Contains(text, "Pending: hinge") != tc.unwrap || tc.name == "extra" && !strings.Contains(text, "must keep") ||
				m.requests[2].Messages[4].Content != tc.raw {
				t.Fatal("wrong source selection")
			}
			reopened := runtimeFor(t, cfg)
			v := replay(t, reopened)
			if v.Messages[2].Content != tc.raw || v.Context.Auto == nil || v.Context.Auto.Policy != "local-summary/v2" {
				t.Fatal("lost source")
			}
			revoked = true
			if _, err := reopened.Replay(t.Context(), session.TenantID, session.SessionID); !errors.Is(err, ports.ErrDenied) {
				t.Fatal("revocation ignored", err)
			}
			revoked = false
			cfg.Context.VersionedTextTool = "lookup"
			if tc.source == "lookup" {
				cfg.Context.VersionedTextTool = ""
			}
			other := runtimeFor(t, cfg)
			if _, err := other.Resume(t.Context(), session.TenantID, session.SessionID); !errors.Is(err, ports.ErrBinding) || len(m.requests) != 3 {
				t.Fatal("source not bound", err)
			}
		})
	}
}

func TestVersionedTextConfig(t *testing.T) {
	cfg := contextSetup(t, &contextModel{})
	cfg.Context.VersionedTextTool = "lookup"
	for _, mode := range []string{"off", "unknown", "write"} {
		switch mode {
		case "unknown":
			cfg.Context.AutoCompactTokens = 1100
			cfg.Context.VersionedTextTool = "unknown"
		case "write":
			cfg.Context.VersionedTextTool = "lookup"
			cfg.Tools[0].Class = ports.NonIdempotent
		}
		if _, err := core.New(cfg); !errors.Is(err, ports.ErrConfig) {
			t.Fatal(mode, err)
		}
	}
}
