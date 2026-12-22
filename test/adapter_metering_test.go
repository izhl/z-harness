package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

type meterProbe struct {
	contextModel
	scenario string
	ids      []ports.AttemptID
}

func (m *meterProbe) SendMetered(_ context.Context, payload json.RawMessage, id ports.AttemptID, start func() error, delta func(string) error) (ports.ModelResponse, *ports.TerminalUsage, error) {
	m.ids = append(m.ids, id)
	r := ports.ModelResponse{FinishReason: "length", Content: "hidden"}
	in, out := 12, 2
	u := &ports.TerminalUsage{AttemptID: id, FinishReason: "length", InputTokens: &in, OutputTokens: &out}
	if m.scenario == "no start" {
		return r, u, nil
	}
	if err := start(); err != nil {
		return r, nil, err
	}
	switch m.scenario {
	case "wrong attempt":
		u.AttemptID = "stale"
	case "missing attempt":
		u.AttemptID = ""
	case "missing finish":
		u.FinishReason = ""
	case "wrong finish":
		u.FinishReason = "stop"
	case "missing input":
		u.InputTokens = nil
	case "missing output":
		u.OutputTokens = nil
	case "negative":
		out = -1
	case "too large":
		in = 1<<30 + 1
	case "zero":
		in, out = 0, 0
	case "conflict":
		r.Usage = ports.Usage{InputTokens: 1, OutputTokens: 2}
	case "changed payload":
		payload[0] = ' '
	case "duplicate start":
		return r, u, start()
	case "incomplete":
		return r, u, ports.ErrModelTruncated
	case "transport":
		return r, u, errors.Join(ports.ErrModelTransport, ports.ErrDenied)
	case "unverified success":
		r.FinishReason = "stop"
		r.Content = "ok"
		r.Usage = ports.Usage{InputTokens: 1, OutputTokens: 1}
		return r, nil, nil
	case "unverified failure":
		r.Usage = ports.Usage{InputTokens: 1, OutputTokens: 1}
		return r, nil, ports.ErrModelOutputLimit
	case "output limit":
		return ports.ModelResponse{}, u, ports.ErrModelOutputLimit
	case "tool limit":
		return ports.ModelResponse{}, u, ports.ErrToolArgsTruncated
	case "invalid arguments":
		u.FinishReason = "tool_calls"
		return ports.ModelResponse{}, u, ports.ErrModelProtocol
	case "explicit zero":
		out = 0
	case "overage":
		in = 600
	case "retry", "reused":
		if len(m.ids) == 1 {
			return ports.ModelResponse{}, u, &ports.ModelHTTPError{StatusCode: 503}
		}
		if m.scenario == "reused" {
			u.AttemptID = m.ids[0]
		}
	}
	return r, u, nil
}

func meterOptions(t *testing.T, m *meterProbe) api.Options {
	t.Helper()
	cfg := options(t)
	cfg.Offline, cfg.Model, cfg.MaxTokens, cfg.MaxAttempts = false, m, 8, 1
	cfg.Window = ports.Window{MaxBytes: 4096, ByteUpperBound: true}
	cfg.TokenBudget = 1000
	cfg.Price = ports.Price{InputMicros: 2, OutputMicros: 3, Source: "fixture", Currency: "CNY"}
	return cfg
}

func TestMeteredEvidence(t *testing.T) {
	for _, scenario := range []string{"wrong attempt", "missing attempt", "missing finish", "wrong finish", "missing input", "missing output", "negative", "too large", "zero", "conflict", "changed payload", "duplicate start", "no start", "incomplete", "transport", "unverified success", "unverified failure", "output limit", "tool limit", "invalid arguments", "explicit zero", "overage"} {
		t.Run(scenario, func(t *testing.T) {
			m := &meterProbe{scenario: scenario}
			cfg := meterOptions(t, m)
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			ack, err := h.Inject(t.Context(), "request", ports.InboxEntry{Text: "ok"})
			v := replay(t, rt)
			ev := budgetEvents(t, h, v.LastSeq)
			if len(m.ids) != 1 || m.ids[0] == "" || len(ev["request/usage-recorded"]) != 1 || len(ev["budget/settled"]) != 1 || len(ev["tool/call-declared"]) != 0 {
				t.Fatal("invalid ledger")
			}
			booked := ev["request/usage-recorded"][0]
			if booked.Attempt != m.ids[0] || booked.Tokens != v.ChargedTokens || booked.Cost != v.CostMicros {
				t.Fatal("wrong ledger owner")
			}
			status := ports.Failed
			if scenario == "unverified success" {
				status = ports.Completed
			}
			if scenario == "overage" {
				status = ports.NeedsVerification
			}
			if ack.Status != status || (err == nil) != (status == ports.Completed) || status != ports.Completed && ack.Output != "" {
				t.Fatal(ack, err)
			}
			switch scenario {
			case "output limit", "tool limit", "invalid arguments":
				if v.ChargedTokens != 14 || v.CostMicros != 30 || booked.Estimated {
					t.Fatal(booked)
				}
			case "explicit zero":
				if v.ChargedTokens != 12 || v.CostMicros != 24 || booked.Estimated {
					t.Fatal(booked)
				}
			case "overage":
				if v.ChargedTokens != 602 || v.CostMicros != 1206 || booked.Estimated || len(ev["budget/reconciliation-required"]) != 1 || !errors.Is(err, ports.ErrModelOutputLimit) {
					t.Fatal(booked, err)
				}
				if _, err = h.Inject(t.Context(), "blocked", ports.InboxEntry{Text: "new"}); !errors.Is(err, ports.ErrUnverified) || len(m.ids) != 1 {
					t.Fatal(err)
				}
			default:
				reserved := ev["budget/reserved"][0]
				if !booked.Estimated || v.EstimatedAttempts != 1 || booked.Tokens != reserved.Tokens || booked.Cost != reserved.Cost {
					t.Fatal("invalid receipt changed charge", booked)
				}
			}
		})
	}
}

func TestMeteredRetry(t *testing.T) {
	for _, scenario := range []string{"retry", "reused"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			m := &meterProbe{scenario: scenario}
			cfg := meterOptions(t, m)
			cfg.MaxAttempts = 2
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			entry := ports.InboxEntry{Text: "ok"}
			ack, err := h.Inject(ctx, "attempt", entry)
			if !errors.Is(err, ports.ErrModelOutputLimit) || len(m.ids) != 2 || m.ids[0] == m.ids[1] {
				t.Fatal(m.ids, err)
			}
			v := replay(t, rt)
			ev := budgetEvents(t, h, v.LastSeq)
			charges := ev["request/usage-recorded"]
			if len(charges) != 2 || charges[0].Attempt != m.ids[0] || charges[1].Attempt != m.ids[1] || !charges[0].Estimated || charges[1].Estimated != (scenario == "reused") {
				t.Fatal(charges)
			}
			second := ev["budget/reserved"][1]
			if scenario == "retry" {
				second.Tokens, second.Cost = 14, 30
			}
			if v.ChargedTokens != charges[0].Tokens+second.Tokens || v.CostMicros != charges[0].Cost+second.Cost {
				t.Fatal("retry settlement")
			}
			if err := rt.Close(ctx); err != nil {
				t.Fatal(err)
			}
			old := cfg
			old.Model = &contextModel{}
			if _, err := runtimeFor(t, old).Resume(ctx, session.TenantID, session.SessionID); !errors.Is(err, ports.ErrBinding) {
				t.Fatal("downgraded meter", err)
			}
			rt = runtimeFor(t, cfg)
			h, err = rt.Resume(ctx, session.TenantID, session.SessionID)
			if err != nil {
				t.Fatal(err)
			}
			again, err := h.Inject(ctx, "attempt", entry)
			restored := replay(t, rt)
			if err != nil || again != ack || len(m.ids) != 2 || restored.ChargedTokens != v.ChargedTokens || restored.CostMicros != v.CostMicros {
				t.Fatal(again, err)
			}
		})
	}
}

func TestMeteredFailover(t *testing.T) {
	ctx := t.Context()
	first, second := &meterProbe{scenario: "retry"}, &meterProbe{scenario: "explicit zero"}
	cfg := meterOptions(t, first)
	cfg.Failover = second
	cfg.MaxAttempts = 2
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	ack, err := h.Inject(ctx, "switch", ports.InboxEntry{Text: "ok"})
	if !errors.Is(err, ports.ErrModelOutputLimit) || ack.Status != ports.Failed || len(first.ids) != 1 || len(second.ids) != 1 || first.ids[0] == second.ids[0] {
		t.Fatal(ack, err)
	}
	v := replay(t, rt)
	ev := budgetEvents(t, h, v.LastSeq)
	charges, attempts := ev["request/usage-recorded"], ev["request/attempt-started"]
	if len(charges) != 2 || len(attempts) != 2 || attempts[1].Route != "fallback" || !charges[0].Estimated ||
		charges[1].Estimated || charges[1].Attempt != second.ids[0] || charges[1].Tokens != 12 || v.CostMicros != charges[0].Cost+24 {
		t.Fatal("wrong failover settlement")
	}
}
