package core_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

func TestReview29TwinAddition(t *testing.T) {
	for _, useBudget := range []bool{false, true} {
		for _, protect := range []bool{false, true} {
			t.Run(fmt.Sprintf("budget_%t_protect_%t", useBudget, protect), func(t *testing.T) {
				m := &rev28Meter{reviewWeighted: &reviewWeighted{contextModel: &contextModel{}}}
				cfg := contextSetup(t, m.contextModel)
				cfg.Model = m
				cfg.MaxTokens = 8
				cfg.Window = ports.Window{MaxBytes: 23300, Tokens: 12080, Revision: "test"}
				if useBudget {
					cfg.Window.Tokens = 0
					cfg.MaxTurnTokens = 12080
				}
				n := 0
				cfg.Tools[0].Execute = func(context.Context, json.RawMessage) (string, error) {
					n++
					if n <= 4 {
						return strings.Repeat("x", 5000), nil
					}
					return strings.Repeat("b", 600), nil
				}
				m.respond = func(i int, _ ports.ModelRequest) (ports.ModelResponse, error) {
					if i == 1 || i == 3 || i == 5 || i == 7 || i == 9 {
						r := callContext("lookup", "{}")
						r.ToolCalls[0].ID = fmt.Sprintf("lookup-%d", i)
						return r, nil
					}
					return contextDone(), nil
				}
				cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
					if protect && a.Operation == "excerpt" && (a.ToolCallID == "lookup-1" || a.ToolCallID == "lookup-3") {
						return ports.ErrDenied
					}
					return nil
				}
				rt := runtimeFor(t, cfg)
				h := create(t, rt)
				for _, s := range []string{"one", "two", "three", "five", "six"} {
					input(t, h, s)
				}
				if replay(t, rt).Context.Version != 0 {
					t.Fatal("early edit")
				}
				m.counts, m.sizes, m.selections = nil, nil, nil
				receipt, err := h.Inject(t.Context(), "four", ports.InboxEntry{Text: strings.Repeat("z", 10000)})
				v := replay(t, rt)
				t.Logf("selection=%v", m.selections)
				t.Logf("sends=%d status=%s error=%v version=%d sizes=%v tokens=%v", len(m.requests), receipt.Status, err, v.Context.Version, m.sizes, m.counts)
				if receipt.Status != ports.Completed || err != nil || len(m.requests) != 11 {
					t.Fatal("missed feasible triple")
				}
				if len(m.counts) > 26 || m.counts[len(m.counts)-1] > 12072 || m.sizes[len(m.sizes)-1] > 23300 {
					t.Fatal("over limits")
				}
				checkMeasuredView(t, v, m.requests[10], 12033)
				m.checkTrials(t, "lookup-5,lookup-7,lookup-9")
				if m.sizes[0] != 31936 || m.counts[0] != 12136 || v.Context.Evidence.WireBytes != 22329 {
					t.Fatal("changed request fixture", m.sizes, m.counts)
				}
			})
		}
	}
}
