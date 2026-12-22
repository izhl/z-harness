package core_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

func TestRev28ContextTwoCosts(t *testing.T) {
	for _, protect := range []bool{false, true} {
		t.Run(fmt.Sprintf("protect_%t", protect), func(t *testing.T) {
			m := &rev28Meter{reviewWeighted: &reviewWeighted{contextModel: &contextModel{}}}
			cfg := contextSetup(t, m.contextModel)
			cfg.Model = m
			cfg.MaxTokens = 8
			cfg.Window = ports.Window{Tokens: 7619, Revision: "test"}
			n := 0
			cfg.Tools[0].Execute = func(context.Context, json.RawMessage) (string, error) {
				n++
				if n == 1 {
					return strings.Repeat("x", 501), nil
				}
				if n == 9 {
					return strings.Repeat("x", 500), nil
				}
				if n == 10 {
					return strings.Repeat("b", 499), nil
				}
				return strings.Repeat("b", 501), nil
			}
			m.respond = func(i int, _ ports.ModelRequest) (ports.ModelResponse, error) {
				if i%2 == 1 && i <= 19 {
					r := callContext("lookup", "{}")
					r.ToolCalls[0].ID = fmt.Sprintf("lookup-%d", i)
					return r, nil
				}
				return contextDone(), nil
			}
			cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
				if protect && a.Operation == "excerpt" && a.ToolCallID == "lookup-17" {
					return ports.ErrDenied
				}
				return nil
			}
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			for i := 1; i <= 10; i++ {
				input(t, h, fmt.Sprintf("turn-%d", i))
			}
			if replay(t, rt).Context.Version != 0 {
				t.Fatal("early edit")
			}
			m.counts, m.sizes, m.selections = nil, nil, nil
			receipt, err := h.Inject(t.Context(), "extra", ports.InboxEntry{Text: strings.Repeat("z", 2325)})
			v := replay(t, rt)
			t.Logf("sends=%d status=%s error=%v version=%d sizes=%v tokens=%v", len(m.requests), receipt.Status, err, v.Context.Version, m.sizes, m.counts)
			if receipt.Status != ports.Completed || err != nil || len(m.requests) != 21 {
				t.Fatal("missed feasible subset")
			}
			if len(m.counts) > 26 {
				t.Fatal("preview limit exceeded", len(m.counts))
			}
			checkMeasuredView(t, v, m.requests[20], 7533)
			m.checkTrials(t, "lookup-3,lookup-5,lookup-7,lookup-9,lookup-11,lookup-13,lookup-15,lookup-19")
			if m.counts[0] != 8891 {
				t.Fatal("changed request fixture", m.counts)
			}
		})
	}
}
