package core_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

// 全集还原两组后仍超 Token 限额，必须从字节仍不足的一对中再补一组。
func TestContextByteGap(t *testing.T) {
	m := &rev28Meter{reviewWeighted: &reviewWeighted{contextModel: &contextModel{}}}
	cfg := contextSetup(t, m.contextModel)
	cfg.Model, cfg.MaxTokens = m, 8
	cfg.Window = ports.Window{MaxBytes: 28500, Tokens: 12350, Revision: "joint"}
	m.respond = func(step int, _ ports.ModelRequest) (ports.ModelResponse, error) {
		if step%2 == 0 || step > 11 {
			return contextDone(), nil
		}
		response := callContext("lookup", "{}")
		response.ToolCalls[0].ID = fmt.Sprintf("lookup-%d", step)
		return response, nil
	}
	cfg.Tools[0].Execute = func(context.Context, json.RawMessage) (string, error) {
		if len(m.requests) == 11 {
			return strings.Repeat("b", 600), nil
		}
		return strings.Repeat("x", 5000), nil
	}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	for _, cmd := range []string{"one", "two", "three", "five", "six", "more"} {
		input(t, h, cmd)
	}
	m.counts, m.sizes, m.selections = nil, nil, nil
	got, err := h.Inject(t.Context(), "question", ports.InboxEntry{Text: strings.Repeat("z", 10000)})
	if err != nil || got.Status != ports.Completed || len(m.requests) != 13 {
		t.Fatal(got, err)
	}
	m.checkTrials(t, "lookup-1,lookup-9,lookup-11")
	v := replay(t, rt)
	checkMeasuredView(t, v, m.requests[12], 12321)
	if m.sizes[0] != 37174 || m.counts[0] != 12424 || v.Context.Evidence.WireBytes != 27567 {
		t.Fatal("unexpected measurements", m.sizes, m.counts)
	}
}
