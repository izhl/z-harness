package main

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

// 同一模拟服务分别经过旧流式端口和可选计量端口。普通响应也沿用同一预留。
type usageModel struct {
	*testModel
	mode string
}

func (m *usageModel) SendDeltas(ctx context.Context, payload json.RawMessage, start func() error, delta func(string) error) (ports.ModelResponse, error) {
	r, err := m.testModel.Send(ctx, payload, start)
	if err != nil {
		return r, err
	}
	r.Usage = ports.Usage{InputTokens: 12, OutputTokens: 2}
	switch m.mode {
	case "length":
		r.FinishReason = "length"
	case "invalid_call":
		r.FinishReason, r.Content = "tool_calls", ""
		r.ToolCalls = []ports.ToolCall{{ID: "call", Name: "count_books", Arguments: json.RawMessage("[]")}}
	case "broken":
		r.FinishReason, r.Content = "", ""
		if err = delta("visible"); err == nil {
			err = ports.ErrModelTruncated
		}
	case "denied":
		r.Content = ""
		err = delta("blocked")
	}
	return r, err
}

type meteredUsageModel struct{ *usageModel }

var _ ports.MeteredModel = meteredUsageModel{}

func (m meteredUsageModel) SendMetered(ctx context.Context, payload json.RawMessage, attempt ports.AttemptID, start func() error, delta func(string) error) (ports.ModelResponse, *ports.TerminalUsage, error) {
	r, err := m.SendDeltas(ctx, payload, start, delta)
	if r.FinishReason == "" {
		return r, nil, err // 未收到完整终态，即使 r.Usage 非空也不作证明。
	}
	proof := &ports.TerminalUsage{
		AttemptID: attempt, FinishReason: r.FinishReason,
		InputTokens: &r.Usage.InputTokens, OutputTokens: &r.Usage.OutputTokens,
	}
	return r, proof, err
}

func TestExternalMeter(t *testing.T) {
	for _, tc := range []struct {
		name    string
		wantErr error
		visible string
	}{
		{"success", nil, "ok"},
		{"length", ports.ErrModelOutputLimit, ""},
		{"invalid_call", ports.ErrModelProtocol, ""},
		{"broken", ports.ErrModelTruncated, "visible"},
		{"denied", ports.ErrDenied, ""},
	} {
		for _, port := range []string{"legacy", "verified"} {
			t.Run(port+"-"+tc.name, func(t *testing.T) {
				ctx := testContext(t)
				model := &usageModel{new(testModel), tc.name}
				cfg := options(t.TempDir(), "")
				cfg.HTTP, cfg.Tools, cfg.Model = nil, nil, model
				if port == "verified" {
					cfg.Model = meteredUsageModel{model}
				}
				cfg.MaxTokens, cfg.TokenBudget, cfg.MaxAttempts = 8, 500, 1
				cfg.Window = ports.Window{MaxBytes: 4096, ByteUpperBound: true}
				cfg.Price = ports.Price{InputMicros: 2, OutputMicros: 5, Currency: "CNY", Source: "test"}
				if tc.name == "denied" {
					cfg.FilterFrame = func(context.Context, string) (string, error) { return "", ports.ErrDenied }
				}
				rt := openRuntime(t, cfg)
				h := create(t, ctx, rt)
				entry := ports.InboxEntry{Text: "ok"}
				a, err := h.Inject(ctx, "one", entry)
				status, output := ports.Failed, ""
				if tc.wantErr == nil {
					status, output = ports.Completed, "ok"
				}
				if !errors.Is(err, tc.wantErr) || a.Status != status || a.Output != output {
					t.Fatal(a, err)
				}
				// 旧端口只在完整成功时采信 Usage。断流没有终态，两者都按预留估扣。
				tokens, cost, estimates := int64(14), int64(34), 0
				if tc.name == "broken" || port == "legacy" && tc.wantErr != nil {
					tokens, cost, estimates = 68, 160, 1
				}
				messages := []ports.Message{{Role: "user", Content: entry.Text}}
				if tc.visible != "" {
					messages = append(messages, ports.Message{Role: "assistant", Content: tc.visible})
				}
				check := func() {
					t.Helper()
					v, err := rt.Replay(ctx, session.TenantID, session.SessionID)
					if err != nil || v.Receipts["one"] != a || !reflect.DeepEqual(v.Messages, messages) ||
						v.ChargedTokens != tokens || v.CostMicros != cost || v.EstimatedAttempts != estimates || model.calls.Load() != 1 {
						t.Fatalf("status=%s messages=%v tokens=%d cost=%d estimated=%d calls=%d err=%v", v.Status, v.Messages, v.ChargedTokens, v.CostMicros, v.EstimatedAttempts, model.calls.Load(), err)
					}
				}
				check()
				if err := rt.Close(ctx); err != nil {
					t.Fatal(err)
				}
				rt = openRuntime(t, cfg)
				h, err = rt.Resume(ctx, session.TenantID, session.SessionID)
				if err != nil {
					t.Fatal(err)
				}
				if again, err := h.Inject(ctx, "one", entry); err != nil || again != a {
					t.Fatal(again, err)
				}
				check()
			})
		}
	}
}
