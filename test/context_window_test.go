package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/sessionlog/jsonl"
)

type meteredModel struct {
	*contextModel
	tokens, reads int
}

func (m *meteredModel) CountInputTokens(_ context.Context, _ json.RawMessage) (int, error) {
	m.reads++
	return m.tokens, nil
}

// 总上限扣除预留与余量后正好容纳 24 个输入 Token。硬限制不允许以零代替未知。
func TestContextWindow(t *testing.T) {
	for _, tc := range []struct {
		name   string
		tokens int
		want   error
	}{
		{"exact", 24, nil},
		{"overflow", 25, ports.ErrModelTooLarge},
		{"unknown", 0, ports.ErrWindowUnknown},
		{"missing counter", -1, ports.ErrWindowUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &meteredModel{contextModel: &contextModel{respond: func(int, ports.ModelRequest) (ports.ModelResponse, error) { return contextDone(), nil }}, tokens: tc.tokens}
			cfg := options(t)
			cfg.Offline, cfg.Model, cfg.MaxTokens = false, m, 8
			if tc.tokens < 0 {
				cfg.Model = m.contextModel
			}
			cfg.Window = ports.Window{Tokens: 34, Margin: 2, Revision: "template-v1"}
			rt := runtimeFor(t, cfg)
			got, err := create(t, rt).Inject(t.Context(), "cmd", ports.InboxEntry{Text: "原始约束"})
			if !errors.Is(err, tc.want) {
				t.Fatal(err)
			}
			reads := m.reads
			view := replay(t, rt)
			if err != nil {
				if got.Status != ports.Failed || len(m.requests) != 0 || len(view.Messages) != 0 || view.ChargedTokens != 0 {
					t.Fatalf("rejected input sent or admitted: %+v", view)
				}
				return
			}
			e := view.Context.Evidence
			if got.Status != ports.Completed || len(m.requests) != 1 || reads == 0 || reads != m.reads ||
				e == nil || e.InputTokens != 24 || e.OutputTokens != 8 || e.Method != ports.TokensExact || e.Window != cfg.Window {
				t.Fatalf("missing or regenerated evidence: %+v", e)
			}
		})
	}
}

// 允许第一次传输失败后重试，但备用路由必须独立容纳同一份冻结输入。
func TestContextWindowRetry(t *testing.T) {
	for _, tc := range []struct {
		name   string
		window ports.Window
		want   error
	}{
		{"compatible", ports.Window{Tokens: 2048, ByteUpperBound: true}, nil},
		{"inherited", ports.Window{}, nil},
		{"incompatible", ports.Window{MaxBytes: 8}, ports.ErrModelTooLarge},
		{"unknown", ports.Window{Tokens: 2048}, ports.ErrWindowUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			primary := &contextModel{respond: func(int, ports.ModelRequest) (ports.ModelResponse, error) {
				return ports.ModelResponse{}, ports.ErrModelTransport
			}}
			fallback := &contextModel{respond: func(int, ports.ModelRequest) (ports.ModelResponse, error) { return contextDone(), nil }}
			cfg := options(t)
			cfg.Offline, cfg.Model, cfg.Failover = false, primary, fallback
			cfg.RetryDelay = time.Nanosecond
			cfg.Window, cfg.FailoverWindow = ports.Window{MaxBytes: 1024}, tc.window
			rt := runtimeFor(t, cfg)
			got, err := create(t, rt).Inject(t.Context(), "q", ports.InboxEntry{Text: "preserve user input"})
			if !errors.Is(err, tc.want) || len(primary.requests) != 1 {
				t.Fatal("primary attempts", len(primary.requests), err)
			}
			v := replay(t, rt)
			if v.Context.Version != 0 {
				t.Fatal("retry selected a different view")
			}
			if err != nil {
				if got.Status != ports.Failed || len(fallback.requests) != 0 || len(v.Messages) != 1 {
					t.Fatalf("incompatible route accepted: %+v", v)
				}
			} else if got.Status != ports.Completed || !reflect.DeepEqual(primary.requests, fallback.requests) || len(v.Messages) != 2 {
				t.Fatal("changed or duplicated logical request")
			}
		})
	}
}

// 工具组刚完成时仍属受保护步骤。超窗不能拆对或重试同一输入。
func TestContextWindowAfterTool(t *testing.T) {
	model := &contextModel{}
	cfg := contextSetup(t, model)
	cfg.Window = ports.Window{MaxBytes: 2048}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	got, err := h.Inject(t.Context(), "tool", ports.InboxEntry{Text: "保留完整结果"})
	if !errors.Is(err, ports.ErrModelTooLarge) || got.Status != ports.Failed || len(model.requests) != 1 {
		t.Fatal("unexpected transfer", got, err, len(model.requests))
	}
	v := replay(t, rt)
	if len(v.Messages) != 3 || len(v.Messages[2].Content) != 6000 || v.Context.Version != 0 {
		t.Fatal("protected step lost")
	}
	sub, err := h.Subscribe(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	counts := map[string]int{}
	for range v.LastSeq {
		e, err := sub.Next(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		counts[e.Type]++
	}
	if counts["request/failed"] != 1 || counts["request/attempt-started"] != 1 || counts["tool/dispatch-recorded"] != 1 {
		t.Fatal("failure evidence", counts)
	}
}

// 旧工具组可缩减到窗口内，保留当前输入和全部历史，不能再次派发工具。
func TestContextWindowPressure(t *testing.T) {
	model := &contextModel{}
	cfg := contextSetup(t, model)
	cfg.Window = ports.Window{MaxBytes: 8192}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	input(t, h, "tool")
	text := strings.Repeat("x", 3000)
	got, err := h.Inject(t.Context(), "tail", ports.InboxEntry{Text: text})
	if err != nil || got.Status != ports.Completed || len(model.requests) != 3 {
		t.Fatal(got, err, len(model.requests))
	}
	v := replay(t, rt)
	wire, err := json.Marshal(model.requests[2])
	if err != nil || len(wire) > cfg.Window.MaxBytes || v.Context.Version != 1 || len(v.Messages[2].Content) != 6000 ||
		len(model.requests[2].Messages) != 5 || model.requests[2].Messages[4].Content != text {
		t.Fatal("unverifiable compaction", err, len(wire), v.Context.Version)
	}
}

// 非法配置在启动时拒绝。路由版本变化后只可重放既有证据，不能继承旧绑定继续发送。
func TestContextWindowConfiguration(t *testing.T) {
	cfg := options(t)
	for _, bad := range []ports.Window{
		{Tokens: -1}, {Margin: 1}, {MaxBytes: -1}, {ByteUpperBound: true},
		{Tokens: 1025, Margin: 1}, {Tokens: 2048, TriggerPercent: 101},
	} {
		cfg.Window = bad
		if _, err := core.New(cfg); !errors.Is(err, ports.ErrConfig) {
			t.Fatalf("accepted %+v: %v", bad, err)
		}
	}
	cfg.Window = ports.Window{MaxBytes: 4096, Revision: "v1"}
	rt := runtimeFor(t, cfg)
	input(t, create(t, rt), "one")
	before := replay(t, rt)
	if err := rt.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	cfg.Window.Revision = "v2"
	reader := runtimeFor(t, cfg)
	if !reflect.DeepEqual(before.Context, replay(t, reader).Context) {
		t.Fatal("changed evidence on replay")
	}
	if _, err := reader.Resume(t.Context(), session.TenantID, session.SessionID); !errors.Is(err, ports.ErrBinding) {
		t.Fatal("unexpected resume", err)
	}
}

// 精确计量可能小于 JSON 字节数，也可能因模板开销大于字节数。
// 在缺少账单时沿用同一预留口径，避免把输入差额算进输出。
func TestContextWindowBudget(t *testing.T) {
	for _, tc := range []struct {
		name         string
		tokens       int
		budget, cost int64
		attempts     int
		want         error
	}{
		{"small token count", 24, 32, 72, 1, nil},
		{"exact retry budget", 24, 64, 144, 2, nil},
		{"template overhead", 500, 508, 1024, 1, nil},
		{"token cap", 500, 507, 1024, 0, ports.ErrLimit},
		{"cost cap", 500, 508, 1023, 0, ports.ErrLimit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &meteredModel{contextModel: &contextModel{respond: func(n int, _ ports.ModelRequest) (ports.ModelResponse, error) {
				if n < tc.attempts {
					return ports.ModelResponse{}, ports.ErrModelTransport
				}
				return contextDone(), nil
			}}, tokens: tc.tokens}
			cfg := options(t)
			cfg.Offline, cfg.Model, cfg.MaxTokens = false, m, 8
			cfg.RetryDelay = time.Nanosecond
			cfg.Window = ports.Window{Tokens: 600}
			cfg.TokenBudget, cfg.MaxCostMicros = tc.budget, tc.cost
			cfg.Price = ports.Price{InputMicros: 2, OutputMicros: 3, Currency: "USD", Source: "fixture"}
			rt := runtimeFor(t, cfg)
			_, err := create(t, rt).Inject(t.Context(), "cost", ports.InboxEntry{Text: "count"})
			if !errors.Is(err, tc.want) {
				t.Fatal(err)
			}
			v := replay(t, rt)
			if err != nil {
				if len(m.requests) != 0 || v.ChargedTokens != 0 || v.CostMicros != 0 {
					t.Fatal("over-budget request sent or charged")
				}
			} else if len(m.requests) != tc.attempts || v.ChargedTokens != tc.budget || v.CostMicros != tc.cost || v.EstimatedAttempts != tc.attempts {
				t.Fatalf("estimated charge mismatch %+v", v)
			}
		})
	}
}

type emptyExtensionLog struct{ ports.SessionLog }

func (l emptyExtensionLog) Create(ctx context.Context, h ports.SessionHeader) (ports.WriteHandle, error) {
	var creation map[string]json.RawMessage
	if err := json.Unmarshal(h.Events[0].Payload, &creation); err != nil {
		return nil, err
	}
	delete(creation, "extension")
	b, err := json.Marshal(creation)
	if err != nil {
		return nil, err
	}
	h.Events[0].Payload = b
	return l.SessionLog.Create(ctx, h)
}

// 旧格式没有可核对的窗口配置。原配置可以恢复，新配置只可回放。
func TestContextWindowLegacyBinding(t *testing.T) {
	cfg := options(t)
	store, err := jsonl.New(cfg.DataDir, cfg.KeyDir)
	if err != nil {
		t.Fatal(err)
	}
	cfg.DataDir, cfg.KeyDir, cfg.Log = "", "", emptyExtensionLog{store}
	rt := runtimeFor(t, cfg)
	input(t, create(t, rt), "legacy")
	if err := rt.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	next := runtimeFor(t, cfg)
	if _, err := next.Resume(t.Context(), session.TenantID, session.SessionID); err != nil {
		t.Fatal(err)
	}
	if err := next.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	cfg.Window = ports.Window{MaxBytes: 4096}
	changed := runtimeFor(t, cfg)
	before := replay(t, changed)
	if _, err := changed.Resume(t.Context(), session.TenantID, session.SessionID); !errors.Is(err, ports.ErrBinding) {
		t.Fatal("missing extension accepted for new window", err)
	}
	if after := replay(t, changed); !reflect.DeepEqual(before, after) {
		t.Fatal("legacy log changed")
	}
}
