package agent_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/agent"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/sessionlog/jsonl"
)

// 把运行中形成的批次在指定持久点截停，使用全新密钥和存储重建。
// 调用者可重新组合终态批次，模拟具有正确校验和但语义非法的适配器输出。
func cut(t *testing.T, batches []ports.CommittedBatch, at string, edit func([]ports.SessionEvent) []ports.SessionEvent) *jsonl.Store {
	t.Helper()
	return cutOccurrence(t, batches, at, 1, edit)
}

func cutOccurrence(t *testing.T, batches []ports.CommittedBatch, at string, n int, edit func([]ports.SessionEvent) []ports.SessionEvent) *jsonl.Store {
	t.Helper()
	dir := t.TempDir()
	store, err := jsonl.New(filepath.Join(dir, "data"), filepath.Join(dir, "keys"))
	if err != nil {
		t.Fatal(err)
	}
	var w ports.WriteHandle
	for _, b := range batches {
		var part []ports.SessionEvent
		for _, e := range b.Events {
			part = append(part, ports.SessionEvent{Type: e.Type, Payload: e.Payload})
		}
		if slices.Contains(names(b), at) {
			n--
		}
		last := n == 0
		if last && edit != nil {
			part = edit(part)
		}
		if w == nil {
			w, err = store.Create(t.Context(), ports.SessionHeader{TenantID: "t", SessionID: "s", Owner: "test", Events: part})
		} else {
			_, err = w.Append(t.Context(), w.LastSeq(), w.Epoch(), part...)
		}
		if err != nil {
			t.Fatal(err)
		}
		if last {
			if err = w.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
			return store
		}
	}
	t.Fatal("missing breakpoint", at)
	return nil
}

func TestPersistentBreakpoints(t *testing.T) {
	for _, tc := range []struct {
		at             string
		enforce, retry bool
		outcome        ports.Status
	}{
		{"inbox/spliced", false, false, ports.Interrupted},
		{"request/envelope-recorded", false, false, ports.Interrupted},
		{"request/attempt-started", false, true, ports.Completed},
		{"request/dispatched", false, false, ports.Interrupted},
		{"request/response-started", true, true, ports.Completed},
		{"request/response-started", false, false, ports.Interrupted},
		{"assistant/frame-committed", false, false, ports.Interrupted},
		{"assistant/message-committed", true, false, ports.Completed},
	} {
		t.Run(tc.at, func(t *testing.T) {
			model := &streamModel{send: func(_ context.Context, _ int, emit func(string) error) (ports.ModelResponse, error) {
				return done, emit("visible")
			}}
			cfg, store := setup(t, model)
			if tc.enforce {
				cfg.FilterOutput = func(_ context.Context, text string) (string, error) { return text, nil }
			}
			_, h := open(t, cfg)
			if _, err := h.Inject(t.Context(), "cmd", ports.InboxEntry{Text: "question"}); err != nil {
				t.Fatal(err)
			}
			copy := cut(t, groups(t, store), tc.at, nil)
			cfg.Log = copy
			r, err := agent.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close(context.Background())
			before := view(t, r)
			if view(t, r).LastSeq != before.LastSeq || model.attempts != 1 {
				t.Fatal("read-only replay advanced")
			}
			for range 2 {
				writer, err := r.Resume(t.Context(), "t", "s")
				if err != nil {
					t.Fatal(err)
				}
				if err = writer.Dispose(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			v := view(t, r)
			if v.Status != tc.outcome || model.attempts != 1 && (!tc.retry || model.attempts != 2) {
				t.Fatal(v.Status, model.attempts)
			}
			if tc.retry && (model.attempts != 2 || event.Digest(model.inputs[0]) != event.Digest(model.inputs[1])) {
				t.Fatal("logical request changed")
			}
			if tc.at == "inbox/spliced" && len(v.Messages) != 0 {
				t.Fatal("unaccepted text in history")
			}
			if tc.at == "assistant/frame-committed" && (len(v.Messages) != 2 || v.Messages[1].Content != "visible") {
				t.Fatal(v.Messages)
			}
			if tc.enforce && tc.retry && v.EstimatedAttempts != 1 {
				t.Fatal("lost buffer not settled")
			}
		})
	}
}

func TestImpossibleTerminalRequiresRepair(t *testing.T) {
	model := &streamModel{send: func(_ context.Context, _ int, emit func(string) error) (ports.ModelResponse, error) {
		return done, emit("held")
	}}
	cfg, store := setup(t, model)
	cfg.FilterOutput = func(_ context.Context, s string) (string, error) { return s, nil }
	_, h := open(t, cfg)
	if _, err := h.Inject(t.Context(), "q", ports.InboxEntry{Text: "hello"}); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"missing-anchor", "isolated-frame"} {
		t.Run(mode, func(t *testing.T) {
			broken := cut(t, groups(t, store), "assistant/message-committed", func(events []ports.SessionEvent) []ports.SessionEvent {
				if mode == "isolated-frame" {
					return events[:1]
				}
				return slices.DeleteFunc(events, func(e ports.SessionEvent) bool { return e.Type == "assistant/message-committed" })
			})
			cfg.Log = broken
			r, err := agent.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close(context.Background())
			n := len(groups(t, broken))
			if _, err = r.Resume(t.Context(), "t", "s"); !errors.Is(err, ports.ErrManualRepair) || model.attempts != 1 || len(groups(t, broken)) != n {
				t.Fatal(err)
			}
		})
	}
}

func TestToolRepairWithoutRedispatch(t *testing.T) {
	executed := 0
	model := &streamModel{send: func(_ context.Context, n int, emit func(string) error) (ports.ModelResponse, error) {
		if n == 1 {
			return ports.ModelResponse{FinishReason: "tool_calls", ToolCalls: []ports.ToolCall{{ID: "c", Name: "read", Arguments: json.RawMessage("{}")}}}, nil
		}
		return done, emit("done")
	}}
	cfg, store := setup(t, model)
	cfg.Tools = []ports.ToolSpec{{Definition: ports.ToolDefinition{Name: "read", Schema: json.RawMessage(`{"type":"object"}`)}, Version: "1", Class: ports.ReadOnly, Execute: func(context.Context, json.RawMessage) (string, error) { executed++; return "value", nil }}}
	cfg.Policy = func(context.Context, ports.TenantID, ports.SessionID, ports.ToolCall) error { return nil }
	_, h := open(t, cfg)
	if _, err := h.Inject(t.Context(), "q", ports.InboxEntry{Text: "go"}); err != nil {
		t.Fatal(err)
	}
	for _, at := range []string{"tool/call-declared", "tool/dispatch-recorded", "tool/outcome-recorded", "tool/result-committed"} {
		t.Run(at, func(t *testing.T) {
			cfg.Log = cut(t, groups(t, store), at, func(es []ports.SessionEvent) []ports.SessionEvent {
				if at == "tool/call-declared" {
					return es[:len(es)-1]
				}
				return es
			})
			var trace []ports.HookStage
			cfg.Hooks = []ports.LoopHook{{Observe: func(_ context.Context, e ports.HookEvent) error {
				trace = append(trace, e.Stage)
				return nil
			}}}
			r, err := agent.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close(context.Background())
			if _, err := r.Resume(t.Context(), "t", "s"); err != nil {
				t.Fatal(err)
			}
			v := view(t, r)
			if err := r.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
			if slices.Contains(trace, ports.HookToolBefore) || slices.Contains(trace, ports.HookToolReturn) || slices.Contains(trace, ports.HookTurnStart) || slices.Contains(trace, ports.HookResultCommit) != (at != "tool/result-committed") {
				t.Fatal("recovery replayed a callback or missed a new result", trace)
			}
			want := "value"
			if at == "tool/call-declared" {
				want = "not_dispatched"
			}
			if at == "tool/dispatch-recorded" {
				want = "outcome_unknown"
			}
			if executed != 1 || len(v.Messages) != 4 || v.Messages[2].Content != want || v.Status != ports.Completed {
				t.Fatal(executed, v)
			}
		})
	}
}

func TestRepairIdentityIgnoresLeaseAndTail(t *testing.T) {
	model := &streamModel{send: func(_ context.Context, _ int, emit func(string) error) (ports.ModelResponse, error) {
		return done, emit("visible")
	}}
	cfg, store := setup(t, model)
	_, h := open(t, cfg)
	if _, err := h.Inject(t.Context(), "q", ports.InboxEntry{Text: "start"}); err != nil {
		t.Fatal(err)
	}
	var original []string
	for n := range 2 {
		target := cut(t, groups(t, store), "assistant/frame-committed", nil)
		if n != 0 {
			w, err := target.AcquireWrite(t.Context(), "t", "s", "new-owner", 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := w.Append(t.Context(), w.LastSeq(), w.Epoch(), event.New("session/lease-acquired", event.Data{Subject: "owner"})); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		cfg.Log = target
		r, err := agent.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			w, err := r.Resume(t.Context(), "t", "s")
			if err != nil {
				t.Fatal(err)
			}
			if err := w.Dispose(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		if err := r.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		var tokens []string
		for _, b := range groups(t, target) {
			for _, e := range b.Events {
				var d event.Data
				if err := json.Unmarshal(e.Payload, &d); err != nil {
					t.Fatal(err)
				}
				if d.RecoveryToken != "" {
					if len(d.RecoveryToken) != 64 || slices.Contains(tokens, d.RecoveryToken) {
						t.Fatal(d.RecoveryToken)
					}
					tokens = append(tokens, d.RecoveryToken)
				}
			}
		}
		if len(tokens) == 0 || n == 1 && !slices.Equal(tokens, original) {
			t.Fatal(tokens, original)
		}
		original = tokens
	}
}

func TestCorrectionTakeover(t *testing.T) {
	var count atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count.Add(1)
		io.WriteString(w, `{"choices":[{"message":{"tool_calls":[{"function":{"arguments":"{"}}]},"finish_reason":"length"}],"usage":{"prompt_tokens":7,"completion_tokens":3}}`)
	}))
	defer server.Close()
	cfg, store := setup(t, nil)
	cfg.Model = nil
	cfg.HTTP = &ports.HTTPOptions{Endpoint: server.URL + "/chat", Model: "local"}
	cfg.CorrectTruncated = true
	cfg.Tools = []ports.ToolSpec{{Definition: ports.ToolDefinition{Name: "read", Schema: json.RawMessage(`{"type":"object"}`)}, Version: "1", Class: ports.ReadOnly, Execute: func(context.Context, json.RawMessage) (string, error) {
		t.Error("executed truncated tool")
		return "", nil
	}}}
	cfg.Policy = func(context.Context, ports.TenantID, ports.SessionID, ports.ToolCall) error { return nil }
	_, h := open(t, cfg)
	if _, err := h.Inject(t.Context(), "cmd", ports.InboxEntry{Text: "ask"}); !errors.Is(err, ports.ErrToolArgsTruncated) || count.Load() != 2 {
		t.Fatal(err, count.Load())
	}
	batches := groups(t, store)
	for _, broken := range []bool{true, false} {
		cfg.Log = cut(t, batches, "request/failed", func(events []ports.SessionEvent) []ports.SessionEvent {
			if broken {
				return events[:len(events)-1]
			}
			return events
		})
		r, err := agent.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close(context.Background())
		if broken {
			if _, err := r.Resume(t.Context(), "t", "s"); !errors.Is(err, ports.ErrCorrupt) || count.Load() != 2 {
				t.Fatal("accepted torn correction batch", err)
			}
			continue
		}
		before := view(t, r)
		if before.ChargedTokens != 10 || before.Correction == nil || before.Correction.Steps != 1 || count.Load() != 2 {
			t.Fatal("incorrect settlement at handoff")
		}
		if _, err := r.Resume(t.Context(), "t", "s"); !errors.Is(err, ports.ErrToolArgsTruncated) {
			t.Fatal(err)
		}
		v := view(t, r)
		if count.Load() != 3 || v.Status != ports.Failed || v.ChargedTokens != 20 || v.Correction == nil || v.Correction.Steps != 2 {
			t.Fatal("reset correction after restart", v.Status, v.ChargedTokens, count.Load())
		}
		if _, err := r.Resume(t.Context(), "t", "s"); err != nil || count.Load() != 3 {
			t.Fatal("redelivery after stop", err)
		}
	}
}
