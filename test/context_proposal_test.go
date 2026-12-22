package core_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

func TestRev28Proposal(t *testing.T) {
	for _, mode := range []string{"valid", "denied", "duplicate", "stale", "same_length", "no_proposal"} {
		t.Run(mode, func(t *testing.T) {
			m := &contextModel{}
			cfg := contextSetup(t, m)
			cfg.Context = ports.ContextOptions{Tools: true, ExcerptBytes: 256}
			cfg.MaxToolResultBytes = 1024
			if mode == "denied" {
				cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
					if a.Operation == "summarize" {
						return ports.ErrDenied
					}
					return nil
				}
			}
			m.respond = func(n int, r ports.ModelRequest) (ports.ModelResponse, error) {
				switch n {
				case 1:
					return callContext("lookup", "{}"), nil
				case 2:
					_, suffix, ok := strings.Cut(r.Messages[2].Content, "[ref:")
					if !ok {
						return ports.ModelResponse{}, ports.ErrModelProtocol
					}
					ref := strings.TrimSuffix(suffix, "]")
					summary := "summary"
					switch mode {
					case "stale":
						ref = strings.Repeat("a", 64)
					case "same_length":
						summary = strings.Repeat("B", 1024)
					case "no_proposal":
						return callContext("lookup", "{}"), nil
					}
					resp := callContext("context_propose", fmt.Sprintf(`{"reference":%q,"summary":%q}`, ref, summary))
					if mode == "duplicate" {
						c := resp.ToolCalls[0]
						c.ID = "second"
						resp.ToolCalls = append(resp.ToolCalls, c)
					}
					return resp, nil
				}
				return contextDone(), nil
			}
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			input(t, h, "a")
			v := replay(t, rt)
			sub, err := h.Subscribe(t.Context(), 0)
			if err != nil {
				t.Fatal(err)
			}
			defer sub.Close()
			var trace []string
			var rejected ports.EventSeq
			var digest string
			var marker bool
			for range v.LastSeq {
				e, err := sub.Next(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				if e.Type == "policy/decision-recorded" && strings.Contains(string(e.Payload), "context_rejected") || e.Type == "context/compaction-applied" {
					trace = append(trace, e.Type)
				}
				if e.Type == "policy/decision-recorded" && strings.Contains(string(e.Payload), "context_rejected") {
					var decision event.Data
					if json.Unmarshal(e.Payload, &decision) != nil || decision.Code != "proposal/v1" ||
						decision.Command != "a" || decision.Step != 2 || decision.Reason == "" ||
						decision.ProposalVersion == nil || *decision.ProposalVersion != 0 {
						t.Fatal("missing proposal decision evidence")
					}
					rejected, digest = e.Seq, event.Digest(decision)
				}
				if e.Type == "context/proposal-rejected" {
					var d event.Data
					if json.Unmarshal(e.Payload, &d) != nil || d.Digest != digest || e.Seq != rejected+1 {
						t.Fatal("unbound proposal marker")
					}
					marker = true
				}
			}
			if len(m.requests) != 3 || len(m.requests[1].Messages[2].Content) != 1097 {
				t.Fatal("first clip not present")
			}
			t.Logf("version=%d second=%d third=%d trace=%v", v.Context.Version, len(m.requests[1].Messages[2].Content), len(m.requests[2].Messages[2].Content), trace)
			switch mode {
			case "valid":
				if v.Context.Version != 1 || len(m.requests[2].Messages[2].Content) != 82 || !strings.HasPrefix(m.requests[2].Messages[2].Content, "summary … [ref:") || !slices.Equal(trace, []string{"context/compaction-applied"}) {
					t.Fatal("expected valid summary")
				}
			case "no_proposal":
				if v.Context.Version != 1 || len(m.requests[2].Messages[2].Content) != 330 || !slices.Equal(trace, []string{"context/compaction-applied"}) {
					t.Fatal("expected automatic excerpt")
				}
			default:
				if !marker || v.Context.Version != 0 || m.requests[1].Messages[2].Content != m.requests[2].Messages[2].Content || !slices.Equal(trace, []string{"policy/decision-recorded"}) {
					t.Fatal("view changed after rejecting explicit proposal")
				}
			}
		})
	}
}
