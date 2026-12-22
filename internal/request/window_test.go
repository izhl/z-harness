package request

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

// 校验窗口、输出预留与字节保护各自的边界，等于硬上限时仍可派发。
func TestWindowLimits(t *testing.T) {
	const size = 100
	logical := ports.ModelRequest{MaxTokens: 30}
	wire := []byte(`{"x":"` + strings.Repeat("x", size-8) + `"}`)
	for _, tc := range []struct {
		name     string
		window   ports.Window
		want     error
		pressure bool
	}{
		{"disabled", ports.Window{}, nil, false},
		{"bytes only", ports.Window{MaxBytes: size}, nil, false},
		{"bytes overflow", ports.Window{MaxBytes: size - 1}, ports.ErrModelTooLarge, true},
		{"token boundary", ports.Window{Tokens: 150, Margin: 20, ByteUpperBound: true}, nil, false},
		{"token overflow", ports.Window{Tokens: 150, Margin: 21, ByteUpperBound: true}, ports.ErrModelTooLarge, true},
		{"unknown hard bound", ports.Window{Tokens: 150}, ports.ErrWindowUnknown, false},
		{"early trigger", ports.Window{Tokens: 250, Margin: 20, TriggerPercent: 50, ByteUpperBound: true}, nil, true},
		{"under trigger", ports.Window{MaxBytes: 201, TriggerPercent: 50}, nil, false},
		{"byte trigger", ports.Window{MaxBytes: 200, TriggerPercent: 50}, nil, true},
		{"both", ports.Window{Tokens: 1000, ByteUpperBound: true, MaxBytes: size - 1}, ports.ErrModelTooLarge, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, err := Measure(t.Context(), nil, "primary", tc.window, logical, wire)
			if !errors.Is(err, tc.want) || e.Pressure() != tc.pressure {
				t.Fatalf("evidence=%+v err=%v", e, err)
			}
			if event.ValidWindow(e, "primary", logical, wire) != (err == nil) {
				t.Fatal("window validation disagrees with admission")
			}
		})
	}
}

type brokenAdapter struct{ ports.ModelAdapter }

func (brokenAdapter) Prepare(context.Context, ports.ModelRequest) (json.RawMessage, error) {
	panic("prepare")
}
func (brokenAdapter) CountInputTokens(context.Context, json.RawMessage) (int, error) { panic("count") }

func TestPreflightCallbacks(t *testing.T) {
	logical := ports.ModelRequest{MaxTokens: 10}
	if _, err := Freeze(t.Context(), brokenAdapter{}, logical); !errors.Is(err, ports.ErrModelProtocol) {
		t.Fatal(err)
	}
	if _, err := Measure(t.Context(), brokenAdapter{}, "primary", ports.Window{}, logical, []byte("{}")); !errors.Is(err, ports.ErrModelProtocol) {
		t.Fatal(err)
	}
}

type localCounter struct {
	ports.ModelAdapter
	n, calls int
	err      error
}

func (m *localCounter) CountInputTokens(_ context.Context, rendered json.RawMessage) (int, error) {
	m.calls++
	rendered[0] = '!'
	return m.n, m.err
}

// 可选计量只读隔离后的最终报文。即使只设字节窗口，仍按同一可信读数计费。
func TestWindowCounter(t *testing.T) {
	logical := ports.ModelRequest{MaxTokens: 50}
	wire := []byte(`{"rendered":"full"}`)
	w := ports.Window{Tokens: 128, Margin: 8}
	m := &localCounter{n: 70}
	for i, cfg := range []ports.Window{{}, {MaxBytes: 128}} {
		e, err := Measure(t.Context(), m, "primary", cfg, logical, wire)
		if err != nil || e.Method != ports.TokensExact || e.InputTokens != 70 || m.calls != i+1 || !event.ValidWindow(e, "primary", logical, wire) {
			t.Fatal("unexpected token measurement", e, err)
		}
	}
	e, err := Measure(t.Context(), m, "primary", w, logical, wire)
	if err != nil || e.Method != "exact" || e.InputTokens != 70 || wire[0] != '{' || !event.ValidWindow(e, "primary", logical, wire) || m.calls != 3 {
		t.Fatalf("unexpected measurement %+v, %v", e, err)
	}
	m.n++
	if _, err := Measure(t.Context(), m, "primary", w, logical, wire); !errors.Is(err, ports.ErrModelTooLarge) {
		t.Fatal("token overflow", err)
	}
	for _, invalid := range []int{-1, 0, 1<<30 + 1} {
		m.n = invalid
		if _, err := Measure(t.Context(), m, "primary", w, logical, wire); !errors.Is(err, ports.ErrWindowUnknown) {
			t.Fatal("invalid measurement", invalid, err)
		}
	}
	m.n, m.err = 1, errors.New("sensitive tokenizer failure")
	if _, err := Measure(t.Context(), m, "primary", w, logical, wire); err != ports.ErrWindowUnknown {
		t.Fatal("counter failure must not leak input", err)
	}
}

// 路由、模板、消息和报文变更都须使旧证据失效，B1 校验时允许尚未提供报文。
func TestWindowEvidence(t *testing.T) {
	w := ports.Window{Tokens: 3000, ByteUpperBound: true, Revision: "template-v1"}
	logical := ports.ModelRequest{Messages: []ports.Message{{Role: "user", Content: "保留约束"}}, MaxTokens: 100}
	wire, _ := json.Marshal(logical)
	e, err := Measure(t.Context(), nil, "primary", w, logical, wire)
	if err != nil || e.Method != "byte_upper_bound" || e.InputTokens != len(wire) || !event.ValidWindow(e, "primary", logical, nil) {
		t.Fatal(e, err)
	}
	other := logical
	other.Feedback = &ports.Feedback{Used: 42}
	if event.ValidWindow(e, "fallback", logical, wire) || event.ValidWindow(e, "primary", other, nil) || event.ValidWindow(e, "primary", logical, append(wire, ' ')) {
		t.Fatal("stale evidence accepted")
	}
	w.Revision = "template-v2"
	next, err := Measure(t.Context(), nil, "primary", w, logical, wire)
	if err != nil || next.Fingerprint == e.Fingerprint {
		t.Fatal("template fingerprint not refreshed")
	}
	e.InputTokens--
	if event.ValidWindow(e, "primary", logical, nil) {
		t.Fatal("tampered count accepted")
	}
}
