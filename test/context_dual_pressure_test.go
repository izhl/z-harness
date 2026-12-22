package core_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

type rev28Meter struct {
	*reviewWeighted
	selections []string
}

func (m *rev28Meter) CountInputTokens(ctx context.Context, wire json.RawMessage) (int, error) {
	var req ports.ModelRequest
	if err := json.Unmarshal(wire, &req); err != nil {
		return 0, err
	}
	var ids []string
	for _, msg := range req.Messages {
		if msg.Role == "tool" && strings.Contains(msg.Content, "[ref:") {
			ids = append(ids, msg.ToolCallID)
		}
	}
	m.selections = append(m.selections, strings.Join(ids, ","))
	return m.reviewWeighted.CountInputTokens(ctx, wire)
}

func (m *rev28Meter) checkTrials(t *testing.T, final string) {
	t.Helper()
	n := len(m.selections) - 1
	if n < 2 || n > 25 || m.selections[0] != "" || m.selections[n] != final {
		t.Fatal("original, trial count or final groups", m.selections)
	}
	seen := map[string]bool{}
	for _, group := range m.selections[1:n] {
		if group == "" || seen[group] {
			t.Fatal("empty or duplicate preview", m.selections)
		}
		seen[group] = true
	}
	if !seen[final] {
		t.Fatal("final groups were not previewed")
	}
}

// A、B、C 分别增加 83、83、34 Token，D、E 各节省 169。对照采用 C+D+E。
func TestRev28ThreeCosts(t *testing.T) {
	for _, useBudget := range []bool{false, true} {
		for _, protect := range []bool{false, true} {
			t.Run(fmt.Sprintf("budget_%t_protect_%t", useBudget, protect), func(t *testing.T) {
				m := &rev28Meter{reviewWeighted: &reviewWeighted{contextModel: &contextModel{}}}
				cfg := contextSetup(t, m.contextModel)
				cfg.Model = m
				cfg.MaxTokens = 8
				cfg.Window = ports.Window{MaxBytes: 18500, Tokens: 7240, Revision: "test"}
				if useBudget {
					cfg.Window.Tokens = 0
					cfg.MaxTurnTokens = 7240
				}
				n := 0
				cfg.Tools[0].Execute = func(context.Context, json.RawMessage) (string, error) {
					n++
					if n == 3 {
						return strings.Repeat("x", 4950), nil
					}
					if n <= 2 {
						return strings.Repeat("x", 5000), nil
					}
					return strings.Repeat("b", 500), nil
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
				receipt, err := h.Inject(t.Context(), "four", ports.InboxEntry{Text: strings.Repeat("z", 5000)})
				v := replay(t, rt)
				t.Logf("sends=%d status=%s error=%v version=%d sizes=%v tokens=%v", len(m.requests), receipt.Status, err, v.Context.Version, m.sizes, m.counts)
				if receipt.Status != ports.Completed || err != nil || len(m.requests) != 11 {
					t.Fatal("missed feasible triple")
				}
				if len(m.counts) > 26 || m.counts[len(m.counts)-1] > 7232 || m.sizes[len(m.sizes)-1] > 18500 {
					t.Fatal("over limits")
				}
				checkMeasuredView(t, v, m.requests[10], 7231)
				m.checkTrials(t, "lookup-5,lookup-7,lookup-9")
				if m.sizes[0] != 22286 || m.counts[0] != 7535 || v.Context.Evidence.WireBytes != 17329 {
					t.Fatal("changed request fixture", m.sizes, m.counts)
				}
			})
		}
	}
}
