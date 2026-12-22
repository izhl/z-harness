package core_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/izhl/z-harness/api/ports"
)

// 仅配置字节窗口，精确计量器仍能报告输入 500 token（含服务端模板），会话总额 200。
func TestAuditBudget(t *testing.T) {
	for _, tokenWindow := range []int{0, 600} {
		m := &meteredModel{contextModel: &contextModel{respond: func(int, ports.ModelRequest) (ports.ModelResponse, error) { return contextDone(), nil }}, tokens: 500}
		cfg := options(t)
		cfg.Offline, cfg.Model, cfg.MaxTokens = false, m, 8
		cfg.TokenBudget = 200
		cfg.Window = ports.Window{Tokens: tokenWindow, MaxBytes: 4096}
		rt := runtimeFor(t, cfg)
		receipt, err := create(t, rt).Inject(t.Context(), "ask", ports.InboxEntry{Text: "a"})
		v := replay(t, rt)
		t.Logf("window=%d userBudget=200 exactInput=500 reads=%d dispatched=%d charged=%d status=%s err=%v", tokenWindow, m.reads, len(m.requests), v.ChargedTokens, receipt.Status, err)
		if !errors.Is(err, ports.ErrLimit) || receipt.Status != ports.Failed || v.ChargedTokens != 0 || m.reads == 0 || len(m.requests) > 0 {
			t.Error("超过会话 Token 总额仍发送")
		}
	}
}

// 合成分词器以四个重复 ASCII 字节为一个 Token，其余字节逐一计数。
// 一组 256 字节结果可编码为 64 个 Token；换成 64 字节摘录与哈希可能反增。
type auditMeter struct {
	*contextModel
	measurements []int
}

func (m *auditMeter) CountInputTokens(_ context.Context, wire json.RawMessage) (int, error) {
	n := len(wire) - 3*bytes.Count(wire, []byte("xxxx"))
	m.measurements = append(m.measurements, n)
	return n, nil
}

func TestAuditReduction(t *testing.T) {
	for _, tc := range []struct {
		ex, limit int
		reject    bool
	}{
		{0, 1488, false}, {64, 1488, false}, {64, 1488 + 40, false}, {64, 1468, true},
	} {
		ex := tc.ex
		meter := &auditMeter{contextModel: &contextModel{}}
		cfg := contextSetup(t, meter.contextModel)
		cfg.Model = meter
		cfg.MaxTokens = 8
		cfg.Window = ports.Window{Tokens: tc.limit, Revision: "quad-x"}
		cfg.Context.ExcerptBytes = ex
		cfg.Tools[0].Execute = func(context.Context, json.RawMessage) (string, error) { return strings.Repeat("x", 256), nil }
		rt := runtimeFor(t, cfg)
		h := create(t, rt)
		input(t, h, "one")
		before := len(meter.measurements)
		receipt, err := h.Inject(t.Context(), "two", ports.InboxEntry{Text: "原始约束two" + strings.Repeat("a", 1000)})
		t.Logf("status=%s sends=%d err=%v", receipt.Status, len(meter.requests), err)
		if tc.reject {
			if receipt.Status != ports.Failed || !errors.Is(err, ports.ErrModelTooLarge) || len(meter.requests) != 2 || replay(t, rt).Context.Version != 0 {
				t.Fatal("新旧视图均超窗时不得提交或重试", receipt, err)
			}
			continue
		}
		if receipt.Status != ports.Completed || err != nil {
			t.Error("原请求能容纳，应能完成")
		}
		v := replay(t, rt)
		counts := meter.measurements[before:]
		t.Logf("excerpt=%d version=%d token_counts=%v", ex, v.Context.Version, counts)
		if v.Context.Version != 0 || len(meter.requests) != 3 || !slices.Contains(counts, 1468) || ex > 0 && !slices.Contains(counts, 1495) {
			t.Error("按 Token 计量未减量，仍提交了变更")
		}
	}
}

func TestAuditRejectedEvidence(t *testing.T) {
	m := &contextModel{}
	cfg := contextSetup(t, m)
	cfg.Window = ports.Window{MaxBytes: 27, Revision: "audit-template-v1"}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	_, err := h.Inject(t.Context(), "check", ports.InboxEntry{Text: "over maximum"})
	v := replay(t, rt)
	if err == nil || len(m.requests) != 0 {
		t.Fatal("未按预期拦截")
	}
	t.Logf("submit error=%v version=%d evidence=%v", err, v.Context.Version, v.Context.Evidence)
	sub, err := h.Subscribe(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	found := false
	for range v.LastSeq {
		e, err := sub.Next(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if e.Type == "request/attempt-started" || e.Type == "budget/reserved" {
			t.Fatal("预检拒绝不应生成尝试")
		}
		if e.Type == "request/failed" {
			var d struct {
				Window                 ports.WindowEvidence
				Attempt, Route, Reason string
			}
			if err := json.Unmarshal(e.Payload, &d); err != nil || d.Attempt != "" || d.Route != "primary" ||
				d.Reason != "context_length_exceeded" || d.Window.Window != cfg.Window || d.Window.WireBytes <= 27 ||
				d.Window.OutputTokens == 0 || len(d.Window.Fingerprint) != 64 || d.Window.Method != ports.TokensUnknown ||
				strings.Contains(string(e.Payload), "over maximum") {
				t.Fatalf("预检拒绝依据错误 %s", e.Payload)
			}
			found = true
		}
	}
	if !found {
		t.Fatal("缺少预检拒绝记录")
	}
}

// 主路由和备路由的输入费用不同，两个尝试相加刚好可负担。
func TestAuditHeterogeneousBudget(t *testing.T) {
	for _, tc := range []struct {
		budget, cost int64
		window       int
		want         error
	}{
		{115, 248, 128, ports.ErrLimit},
		{116, 248, 128, nil},
		{196, 248, 128, nil},
		{116, 247, 128, ports.ErrLimit},
		{116, 248, 17, ports.ErrModelTooLarge},
	} {
		budget := tc.budget
		p := &meteredModel{contextModel: &contextModel{respond: func(int, ports.ModelRequest) (ports.ModelResponse, error) {
			return ports.ModelResponse{}, ports.ErrModelTransport
		}}, tokens: 90}
		f := &meteredModel{contextModel: &contextModel{respond: func(int, ports.ModelRequest) (ports.ModelResponse, error) { return contextDone(), nil }}, tokens: 10}
		cfg := options(t)
		cfg.Offline, cfg.Model, cfg.Failover, cfg.MaxTokens = false, p, f, 8
		cfg.TokenBudget, cfg.MaxCostMicros = budget, tc.cost
		cfg.Price = ports.Price{InputMicros: 2, OutputMicros: 3, Currency: "USD", Source: "fixture"}
		cfg.Window = ports.Window{Tokens: 128, Revision: "p"}
		cfg.FailoverWindow = ports.Window{Tokens: tc.window, Revision: "f"}
		cfg.RetryDelay = time.Nanosecond
		rt := runtimeFor(t, cfg)
		receipt, err := create(t, rt).Inject(t.Context(), "ask", ports.InboxEntry{Text: "ask"})
		v := replay(t, rt)
		t.Logf("budget=%d counterCallsPrimary=%d fallback=%d primarySends=%d fallbackSends=%d charged=%d status=%s err=%v", budget, p.reads, f.reads, len(p.requests), len(f.requests), v.ChargedTokens, receipt.Status, err)
		if len(p.requests) != 1 || f.reads == 0 {
			t.Error("未按实际备用路由预检")
		}
		if tc.want != nil {
			if !errors.Is(err, tc.want) || len(f.requests) != 0 || v.ChargedTokens != 98 || v.CostMicros != 204 || v.EstimatedAttempts != 1 || receipt.Status != ports.Failed {
				t.Error("备用路由余额不足时错误派发或结算")
			}
		} else if err != nil || receipt.Status != ports.Completed || len(f.requests) != 1 || v.ChargedTokens != 116 || v.CostMicros != 248 || v.EstimatedAttempts != 2 || f.reads < 2 {
			t.Error("可负担的备用路由未使用")
		}
	}
}

// 单次 Token 窗关闭时，按轮次或按会话设限仍要求可证明的计量。
func TestBudgetWithoutTokenWindow(t *testing.T) {
	for _, tc := range []struct {
		name         string
		exact, bound bool
		turn, cost   int64
		want         error
	}{
		{"unknown input", false, false, 0, 0, ports.ErrWindowUnknown},
		{"declared bound", false, true, 0, 0, nil},
		{"unknown price basis", false, false, 0, 1024, ports.ErrWindowUnknown},
		{"exact input", true, false, 508, 1024, nil},
		{"turn short", true, false, 507, 1024, ports.ErrLimit},
		{"cost short", true, false, 508, 1023, ports.ErrLimit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &meteredModel{contextModel: &contextModel{respond: func(int, ports.ModelRequest) (ports.ModelResponse, error) { return contextDone(), nil }}, tokens: 500}
			cfg := options(t)
			cfg.Offline, cfg.Model, cfg.MaxTokens = false, m.contextModel, 8
			if tc.exact {
				cfg.Model = m
			}
			if tc.bound {
				cfg.Window = ports.Window{MaxBytes: 4096, ByteUpperBound: true}
			}
			cfg.TokenBudget, cfg.MaxTurnTokens, cfg.MaxCostMicros = 2048, tc.turn, tc.cost
			cfg.Price = ports.Price{InputMicros: 2, OutputMicros: 3, Currency: "USD", Source: "normalized"}
			rt := runtimeFor(t, cfg)
			_, err := create(t, rt).Inject(t.Context(), "ask", ports.InboxEntry{Text: "inputs"})
			reads := m.reads
			v := replay(t, rt)
			if !errors.Is(err, tc.want) || reads != m.reads {
				t.Fatal(err)
			}
			if tc.want != nil {
				if len(m.requests) != 0 || v.ChargedTokens != 0 || v.CostMicros != 0 {
					t.Fatal("拒绝后仍发送或计费")
				}
				return
			}
			if len(m.requests) != 1 || v.Context.Evidence == nil || v.EstimatedAttempts != 1 {
				t.Fatal("缺少无账单结算依据")
			}
			e := v.Context.Evidence
			if tc.exact && (e.Method != ports.TokensExact || e.InputTokens != 500) || tc.bound && (e.Method != ports.TokensByBytes || e.InputTokens != e.WireBytes) ||
				v.CostMicros != int64(e.InputTokens)*2+24 || v.ChargedTokens != int64(e.InputTokens)+8 {
				t.Fatalf("未沿用同一预留口径 %+v", e)
			}
		})
	}
}

func TestHardBudgetBinding(t *testing.T) {
	cfg := options(t)
	cfg.TokenBudget = 1 << 20
	rt := runtimeFor(t, cfg)
	create(t, rt)
	if err := rt.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	cfg.TokenBudget = 0
	other := runtimeFor(t, cfg)
	if _, err := other.Resume(t.Context(), session.TenantID, session.SessionID); !errors.Is(err, ports.ErrBinding) {
		t.Fatal("重启后硬限被降级", err)
	}

	// 旧记录的绑定未区分显式默认值。升级可按原值继续，但缺少上界仍须拒发。
	legacy := options(t)
	old := runtimeFor(t, legacy)
	create(t, old)
	if err := old.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	legacy.TokenBudget = 1 << 20
	next := runtimeFor(t, legacy)
	h, err := next.Resume(t.Context(), session.TenantID, session.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = h.Inject(t.Context(), "unknown", ports.InboxEntry{Text: "probe"}); !errors.Is(err, ports.ErrWindowUnknown) {
		t.Fatal("恢复时未执行硬预算", err)
	}
}
