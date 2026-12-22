package core_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

// Two very compressible groups pay off in wire bytes but cost tokens.
// The third group saves both, and pairing it with either earlier one fits.
func TestReview27JointPressure(t *testing.T) {
	for _, useBudget := range []bool{false, true} {
		for _, protect := range []bool{false, true} {
			t.Run(fmt.Sprintf("budget_%t_protect_%t", useBudget, protect), func(t *testing.T) {
				m := &reviewWeighted{contextModel: &contextModel{}}
				cfg := contextSetup(t, m.contextModel)
				cfg.Model = m
				cfg.MaxTokens = 8
				cfg.Window = ports.Window{MaxBytes: 12000, Tokens: 3408, Revision: "test"}
				if useBudget {
					cfg.Window.Tokens = 0
					cfg.MaxTurnTokens = 3408
				}
				n := 0
				cfg.Tools[0].Execute = func(context.Context, json.RawMessage) (string, error) {
					n++
					if n <= 2 {
						return strings.Repeat("x", 5000), nil
					}
					return strings.Repeat("b", 500), nil
				}
				m.respond = func(i int, _ ports.ModelRequest) (ports.ModelResponse, error) {
					if i == 1 || i == 3 || i == 5 {
						r := callContext("lookup", "{}")
						r.ToolCalls[0].ID = fmt.Sprintf("lookup-%d", i)
						return r, nil
					}
					return contextDone(), nil
				}
				cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
					if protect && a.Operation == "excerpt" && a.ToolCallID == "lookup-1" {
						return ports.ErrDenied
					}
					return nil
				}
				rt := runtimeFor(t, cfg)
				h := create(t, rt)
				for _, s := range []string{"one", "two", "three"} {
					input(t, h, s)
				}
				if replay(t, rt).Context.Version != 0 {
					t.Fatal("early edit")
				}
				m.counts, m.sizes = nil, nil
				receipt, err := h.Inject(t.Context(), "four", ports.InboxEntry{Text: strings.Repeat("z", 2000)})
				v := replay(t, rt)
				t.Logf("sends=%d status=%s error=%v version=%d sizes=%v tokens=%v", len(m.requests), receipt.Status, err, v.Context.Version, m.sizes, m.counts)
				if receipt.Status != ports.Completed || err != nil || len(m.requests) != 7 {
					t.Fatal("missed feasible complementary pair")
				}
				if len(m.counts) > 26 || m.counts[len(m.counts)-1] > 3400 || m.sizes[len(m.sizes)-1] > 12000 {
					t.Fatal("over limits")
				}
				checkMeasuredView(t, v, m.requests[6], 3379)
			})
		}
	}
}
