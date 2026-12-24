package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

// Read a trace only after closing its runtime. An observer error must not
// suppress the next observer or change the command's result.
type hookTrace []ports.HookEvent

func (tr *hookTrace) observe(_ context.Context, e ports.HookEvent) error {
	*tr = append(*tr, e)
	return errors.New("synthetic observer failure")
}

func (tr hookTrace) stages(t *testing.T, want string) {
	t.Helper()
	var stages []string
	for _, e := range tr {
		stages = append(stages, string(e.Stage))
		if e.Seq == 0 || e.TurnSeq == 0 || e.TurnSeq > e.Seq {
			t.Fatal("missing anchor", e.Stage)
		}
	}
	if strings.Join(stages, " ") != want {
		t.Fatalf("got %v, want %s", stages, want)
	}
}

func closeHooks(t *testing.T, rt api.Runtime) {
	t.Helper()
	if err := rt.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func allowDispatch(context.Context, ports.HookEvent) (ports.HookDecision, error) {
	return ports.HookAllow, nil
}

func TestHookModelGate(t *testing.T) {
	var sends atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { sends.Add(1) }))
	defer server.Close()
	for _, mode := range []string{"missing", "deny", "invalid", "error", "panic", "budget"} {
		t.Run(mode, func(t *testing.T) {
			cfg, _ := approvalConfig(t, "unused")
			cfg.Model = nil
			cfg.HTTP = &ports.HTTPOptions{Endpoint: server.URL + "/chat", Model: "local", APIKey: func(context.Context) (string, error) {
				if mode == "missing" {
					return "", ports.ErrModelCredential
				}
				return "HIDDEN", nil
			}}
			if mode == "budget" {
				cfg.TokenBudget = 1
				cfg.Window = ports.Window{ByteUpperBound: true, MaxBytes: 1 << 20}
			}
			var first, second hookTrace
			var decisions []int
			type private struct{}
			cfg.Hooks = []ports.LoopHook{
				{Observe: func(ctx context.Context, e ports.HookEvent) error {
					if ctx.Value(private{}) != nil {
						t.Error("inherited private value")
					}
					first = append(first, e)
					panic("HIDDEN")
				}, PolicyID: "first/v1", Decide: func(ctx context.Context, e ports.HookEvent) (ports.HookDecision, error) {
					if e.Stage != ports.HookModelBefore || ctx.Value(private{}) != nil {
						t.Error("invalid decision input")
					}
					decisions = append(decisions, 1)
					return ports.HookAllow, nil
				}},
				{Observe: second.observe, PolicyID: "second/v1", Decide: func(context.Context, ports.HookEvent) (ports.HookDecision, error) {
					decisions = append(decisions, 2)
					switch mode {
					case "panic":
						panic("HIDDEN")
					case "error":
						return ports.HookAllow, errors.New("HIDDEN")
					case "invalid":
						return 99, nil
					}
					return ports.HookDeny, nil
				}},
				{PolicyID: "third/v1", Decide: func(context.Context, ports.HookEvent) (ports.HookDecision, error) {
					t.Error("decision after veto")
					return ports.HookAllow, nil
				}},
			}
			rt := runtimeFor(t, cfg)
			cfg.Hooks[1].Decide = allowDispatch
			h := create(t, rt)
			r, err := h.Inject(context.WithValue(t.Context(), private{}, "HIDDEN"), "HIDDEN", ports.InboxEntry{Text: "HIDDEN"})
			v := replay(t, rt)
			closeHooks(t, rt)
			if sends.Load() != 0 || err == nil || r.Status != ports.Failed || v.Status != ports.Failed || !slices.Equal(first, second) {
				t.Fatal("unexpected send, receipt or observer order", r.Status, err, sends.Load())
			}
			data, _ := json.Marshal(second)
			if strings.Contains(string(data)+err.Error(), "HIDDEN") {
				t.Fatal("diagnostic leak")
			}
			var reserve, settled int64
			var intent ports.EventSeq
			for _, b := range approvalBatches(t, cfg.Log) {
				for _, e := range b.Events {
					switch e.Type {
					case "budget/reserved":
						reserve = payload(t, e).Tokens
					case "budget/settled":
						settled = payload(t, e).Tokens
					case "request/dispatched":
						intent = e.Seq
					}
				}
			}
			if mode == "missing" || mode == "budget" {
				if len(decisions) != 0 || v.ChargedTokens != 0 || v.EstimatedAttempts != 0 || intent != 0 || settled != 0 {
					t.Fatal("preflight caused dispatch or charge")
				}
				if mode == "missing" {
					if reserve == 0 || !errors.Is(err, ports.ErrModelCredential) {
						t.Fatal("missing credential reservation", err)
					}
					second.stages(t, "turn.start step.start attempt.start attempt.end step.end turn.end")
				} else {
					if reserve != 0 || !errors.Is(err, ports.ErrLimit) {
						t.Fatal("budget bypass", err)
					}
					second.stages(t, "turn.start turn.end")
				}
				return
			}
			second.stages(t, "turn.start step.start attempt.start model.before model.blocked attempt.end step.end turn.end")
			if !slices.Equal(decisions, []int{1, 2}) || !errors.Is(err, ports.ErrDenied) || intent == 0 || second[3].Seq != intent || second[4].Seq != intent || second[5].IntentSeq != intent || reserve == 0 || reserve != settled || settled != v.ChargedTokens || v.EstimatedAttempts != 1 {
				t.Fatal("incorrect intent or settlement", decisions, reserve, settled, err)
			}
		})
	}
}

func TestHookRetry(t *testing.T) {
	cfg := options(t)
	cfg.Offline = false
	cfg.RetryDelay = time.Nanosecond
	var sends int
	cfg.Model = modelFunc(func(_ context.Context, _ json.RawMessage, start func() error) (ports.ModelResponse, error) {
		sends++
		if sends == 1 {
			return ports.ModelResponse{}, ports.ErrModelTransport
		}
		return ports.ModelResponse{FinishReason: "stop", Content: "done", Usage: ports.Usage{InputTokens: 3, OutputTokens: 2}}, start()
	})
	var tr hookTrace
	cfg.Hooks = []ports.LoopHook{{Observe: tr.observe, PolicyID: "retry/v1", Decide: allowDispatch}}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	input := ports.InboxEntry{Text: "retry"}
	r, err := h.Inject(t.Context(), "request", input)
	if err != nil || r.Status != ports.Completed {
		t.Fatal("retry failed", err)
	}
	if again, err := h.Inject(t.Context(), "request", input); err != nil || again != r {
		t.Fatal("duplicate receipt changed")
	}
	v := replay(t, rt)
	closeHooks(t, rt)
	tr.stages(t, "turn.start step.start attempt.start model.before model.return attempt.end attempt.start model.before model.return attempt.end step.end turn.end")
	if sends != 2 || v.EstimatedAttempts != 1 || tr[5].ChargedTokens+5 != v.ChargedTokens || tr[3].Attempt != 1 || tr[7].Attempt != 2 || tr[7].Step != 1 || tr[7].Seq <= tr[5].Seq {
		t.Fatal("retry doubled a step or lost settlement")
	}
}

func TestHookHandoff(t *testing.T) {
	cfg, count := approvalConfig(t, "allowed", "veto", "rejected")
	for i := range cfg.Tools {
		cfg.Tools[i].Class = ports.NonIdempotent
	}
	var tr hookTrace
	rules := []ports.LoopHook{
		{PolicyID: "audit/v1", Decide: allowDispatch},
		{PolicyID: "restrict/v1", Decide: func(_ context.Context, e ports.HookEvent) (ports.HookDecision, error) {
			if e.Tool == "veto" {
				return ports.HookDeny, nil
			}
			return ports.HookAllow, nil
		}},
	}
	cfg.Hooks = rules
	rt := runtimeFor(t, cfg)
	a := pause(t, rt)
	cmd := control(a, "yes", "allowed", ports.Approve)
	receipt := submit(t, rt, cmd)
	before := replay(t, rt)
	closeHooks(t, rt)
	if count.Load() != 0 || before.Pending == nil || before.Pending.Items[0].Decision != "approved" {
		t.Fatal("partial approval executed or lost")
	}
	for _, changed := range [][]ports.LoopHook{nil, rules[:1], {rules[1], rules[0]}, {{PolicyID: "audit/v2", Decide: allowDispatch}, rules[1]}} {
		cfg.Hooks = changed
		rt = runtimeFor(t, cfg)
		if _, err := rt.Resume(t.Context(), session.TenantID, session.SessionID); !errors.Is(err, ports.ErrBinding) {
			t.Fatal("changed policy resumed", err)
		}
		if _, err := rt.SubmitControl(t.Context(), control(a, "no", "rejected", ports.Reject)); !errors.Is(err, ports.ErrBinding) {
			t.Fatal("changed policy wrote control", err)
		}
		if !reflect.DeepEqual(before, replay(t, rt)) {
			t.Fatal("changed history")
		}
		closeHooks(t, rt)
	}
	cfg.Hooks = append([]ports.LoopHook{{Observe: tr.observe}}, rules...)
	rt = runtimeFor(t, cfg)
	submit(t, rt, control(a, "no", "rejected", ports.Reject))
	if count.Load() != 0 {
		t.Fatal("approval barrier")
	}
	final := control(a, "last", "veto", ports.Approve)
	end := submit(t, rt, final)
	if submit(t, rt, cmd) != receipt || submit(t, rt, final) != end {
		t.Fatal("duplicate control changed receipt")
	}
	v := replay(t, rt)
	closeHooks(t, rt)
	tr.stages(t, "approval.decision approval.decision tool.blocked approval.resume tool.before tool.return tool.before tool.blocked result.commit result.commit result.commit step.end step.start attempt.start model.before model.return attempt.end step.end turn.end")
	if count.Load() != 1 || v.Status != ports.Completed || len(v.Unverified) != 0 || len(v.Messages) != 6 || tr[2].Code != "approval_rejected" || tr[7].Code != "hook_denied" || tr[2].IntentSeq != 0 || tr[7].IntentSeq == 0 {
		t.Fatal("incorrect approval or dispatch")
	}
	declarations := []ports.EventSeq{tr[4].CallSeq, tr[6].CallSeq, tr[2].CallSeq}
	for i, want := range []string{"allowed", "denied", "approval_rejected"} {
		m := v.Messages[i+2]
		if m.ToolCallID != a.Calls[i].ID || m.Content != want || declarations[i] == 0 || tr[8+i].CallSeq != declarations[i] {
			t.Fatal("result order or pairing", i)
		}
	}
	tr = nil
	rt = runtimeFor(t, cfg)
	if !reflect.DeepEqual(v, replay(t, rt)) {
		t.Fatal("replay changed")
	}
	if _, err := rt.(api.LiveRuntime).Progress(t.Context(), session.TenantID, session.SessionID, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.Resume(t.Context(), session.TenantID, session.SessionID); err != nil {
		t.Fatal(err)
	}
	closeHooks(t, rt)
	if len(tr) != 0 || count.Load() != 1 {
		t.Fatal("replay or recovery repeated work")
	}
}

func TestHookConfiguration(t *testing.T) {
	valid := ports.LoopHook{PolicyID: "v1", Decide: allowDispatch}
	for _, hooks := range [][]ports.LoopHook{{{}}, {{Decide: allowDispatch}}, {{PolicyID: "unused"}}, {valid, valid}} {
		cfg := options(t)
		cfg.Hooks = hooks
		if _, err := core.New(cfg); !errors.Is(err, ports.ErrConfig) {
			t.Fatal("accepted invalid hook configuration", err)
		}
	}
}
