package agent_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/agent"
)

// Count entry before even checking the adapter's context. A cooperative
// adapter returning immediately on cancellation still counts as a call.
type permitModel struct {
	hits   *atomic.Int32
	method string
}

func (m permitModel) Prepare(_ context.Context, q ports.ModelRequest) (json.RawMessage, error) {
	return json.Marshal(q)
}
func (m permitModel) Send(ctx context.Context, _ json.RawMessage, start func() error) (ports.ModelResponse, error) {
	return m.enter(ctx, "send", start)
}

func (m permitModel) enter(ctx context.Context, method string, start func() error) (ports.ModelResponse, error) {
	m.hits.Add(1)
	if m.method != method {
		return ports.ModelResponse{}, ports.ErrModelProtocol
	}
	if err := ctx.Err(); err != nil {
		return ports.ModelResponse{}, err
	}
	return ports.ModelResponse{FinishReason: "stop", Content: "ok"}, start()
}

type permitDeltas struct{ permitModel }

func (m permitDeltas) SendDeltas(ctx context.Context, _ json.RawMessage, start func() error, _ func(string) error) (ports.ModelResponse, error) {
	return m.enter(ctx, "delta", start)
}

type permitMetered struct{ permitModel }

func (m permitMetered) SendMetered(ctx context.Context, _ json.RawMessage, _ ports.AttemptID, start func() error, _ func(string) error) (ports.ModelResponse, *ports.TerminalUsage, error) {
	answer, err := m.enter(ctx, "metered", start)
	return answer, nil, err
}

func permitAdapter(kind string, hits *atomic.Int32) ports.ModelAdapter {
	m := permitModel{hits, kind}
	switch kind {
	case "delta":
		return permitDeltas{m}
	case "metered":
		return permitMetered{m}
	default:
		return m
	}
}

func TestModelPermit(t *testing.T) {
	for _, scope := range []string{"task", "goal"} {
		for _, kind := range []string{"send", "delta", "metered", "http", "sse"} {
			for _, test := range []struct{ stage, hook string }{
				{"clock", "off"}, {"clock", "observe"}, {"clock", "allow"},
				{"timer", "off"}, {"timer", "observe"}, {"timer", "allow"},
				{"valid", "off"}, {"valid", "observe"}, {"valid", "allow"}, {"valid", "deny"},
			} {
				t.Run(scope+"/"+kind+"/"+test.stage+"/"+test.hook, func(t *testing.T) {
					checkModelEntry(t, scope, kind, test.stage, test.hook)
				})
			}
		}
	}
}

func checkModelEntry(t *testing.T, scope, kind, stage, hook string) {
	cfg, store := setup(t, nil)
	cfg.Task = ports.TaskPolicy{ID: "check", Check: func(context.Context, []ports.Message) ports.TaskAssessment { return ports.TaskAssessment{} }}
	if scope == "goal" {
		cfg.Task.Goal = ports.GoalLimits{Items: 1, MaxRounds: 2, MaxRoundSteps: 2}
	}
	var hits, keys, decisions atomic.Int32
	if kind == "http" || kind == "sse" {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			if kind == "sse" {
				w.Header().Set("Content-Type", "text/event-stream")
				io.WriteString(w, "data: "+`{"choices":[{"delta":{"content":"ok"},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
				return
			}
			io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`)
		}))
		defer srv.Close()
		cfg.Model = nil
		cfg.HTTP = &ports.HTTPOptions{Endpoint: srv.URL + "/chat", Model: "local", Stream: kind == "sse", Timeout: 5 * time.Second}
		if scope == "goal" && kind == "sse" {
			cfg.HTTP.APIKey = func(context.Context) (string, error) { keys.Add(1); return "synthetic", nil }
		}
	} else {
		cfg.Model = permitAdapter(kind, &hits)
	}
	switch hook {
	case "observe":
		cfg.Hooks = []ports.LoopHook{{Observe: func(context.Context, ports.HookEvent) error { return nil }}}
	case "allow", "deny":
		cfg.Hooks = []ports.LoopHook{{PolicyID: "gate", Decide: func(context.Context, ports.HookEvent) (ports.HookDecision, error) {
			decisions.Add(1)
			if hook == "deny" {
				return ports.HookDeny, nil
			}
			return ports.HookAllow, nil
		}}}
	}
	clock := &permitClock{}
	cfg.Clock = clock
	cfg.MaxTurnDuration = time.Minute
	if stage == "timer" {
		cfg.MaxTurnDuration = 350 * time.Millisecond
	}
	parent := captureTurn(&cfg)
	var written atomic.Int32
	cfg.Log = permitLog{SessionLog: store, wait: func() {
		written.Add(1)
		switch stage {
		case "clock":
			clock.expired.Store(true)
		case "timer":
			<-parent().Done()
		}
	}}
	rt, h := open(t, cfg)
	receipt, err := h.Inject(t.Context(), "first", ports.InboxEntry{Text: "first"})
	v := view(t, rt)
	if written.Load() != 1 || len(v.Task.Attempts) != 1 || v.Task.ToolDispatches != 0 || receipt != v.Receipts["first"] || receipt.Ack != "executed" {
		t.Fatal("missing durable intent or receipt", err)
	}
	if (stage == "timer") != errors.Is(parent().Err(), context.DeadlineExceeded) || (kind == "sse" && scope == "goal") != (keys.Load() == 1) {
		t.Fatal("wrong clock or credential path")
	}
	a := v.Task.Attempts[0]
	if !a.Dispatched || a.Reserved <= 0 || v.EstimatedAttempts != 1 || a.Estimated != a.Reserved || v.ChargedTokens != a.Reserved || a.Settled != (scope == "goal") || scope == "goal" && a.Charged != a.Reserved {
		t.Fatal("wrong settlement")
	}
	var wantHits int32
	if stage == "valid" && hook != "deny" {
		wantHits = 1
		if err != nil || receipt.Status != ports.Completed || a.ResponseStarted != (scope == "goal") || a.Outcome != "succeeded" || len(v.TaskHistory) != 1 || v.TaskHistory[0].Reason != "satisfied" {
			t.Fatal("valid send rejected", err)
		}
	} else {
		reason, want := "deadline", ports.ErrLimit
		if hook == "deny" {
			reason, want = "policy_blocked", ports.ErrDenied
		}
		if !errors.Is(err, want) || v.Status != ports.Failed || receipt.Status != ports.Failed || v.Task.Failure != reason || a.Outcome != reason || a.ResponseStarted || len(v.TaskHistory) != 0 {
			t.Errorf("wrong outcome after dispatch: entered=%d reason=%s err=%v", hits.Load(), a.Outcome, err)
		}
	}
	if stage == "valid" && (hook == "allow" || hook == "deny") && decisions.Load() != 1 || hits.Load() != wantHits {
		t.Errorf("unexpected entry count: calls=%d decisions=%d", hits.Load(), decisions.Load())
	}
	if err := rt.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	checkPermitRestart(t, cfg, v)
	var settlements, dispatches, responses int
	for _, b := range groups(t, store) {
		for _, e := range b.Events {
			switch e.Type {
			case "request/dispatched":
				dispatches++
			case "request/response-started":
				responses++
			case "budget/settled":
				settlements++
			}
		}
	}
	if settlements != 1 || dispatches != 1 || responses != int(wantHits) || written.Load() != 1 || hits.Load() != wantHits {
		t.Fatal("dispatch or settlement count after recovery", hits.Load(), settlements)
	}
}

func captureTurn(cfg *api.Options) func() context.Context {
	var turn context.Context
	cfg.Policy = func(context.Context, ports.TenantID, ports.SessionID, ports.ToolCall) error { return nil }
	cfg.Discover = func(ctx context.Context, _ ports.TenantID, _ ports.SessionID, _ int, _ []ports.ToolDefinition) ([]string, error) {
		turn = ctx
		return nil, nil
	}
	return func() context.Context { return turn }
}

func checkPermitRestart(t *testing.T, cfg api.Options, before ports.ReplayView) {
	t.Helper()
	for range 2 {
		rt, err := agent.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		h, err := rt.Resume(t.Context(), "t", "s")
		if err != nil {
			t.Fatal(err)
		}
		if err := h.Dispose(t.Context()); err != nil {
			t.Fatal(err)
		}
		after := view(t, rt)
		if err := rt.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		before.LastSeq += 2
		if !reflect.DeepEqual(before, after) {
			t.Fatal("changed task, receipt or ledger after restart")
		}
	}
}

// A checked task permits a single ordinary attempt. Use an ordinary turn
// to exercise the retry route with an already expired parent timer.
func TestFallbackPermit(t *testing.T) {
	for _, kind := range []string{"send", "delta", "metered"} {
		t.Run(kind, func(t *testing.T) {
			first := &streamModel{send: func(context.Context, int, func(string) error) (ports.ModelResponse, error) {
				return ports.ModelResponse{}, ports.ErrModelTransport
			}}
			cfg, store := setup(t, first)
			var hits, written atomic.Int32
			cfg.Failover = permitAdapter(kind, &hits)
			cfg.MaxTurnDuration = 350 * time.Millisecond
			parent := captureTurn(&cfg)
			cfg.Log = permitLog{SessionLog: store, wait: func() {
				if written.Add(1) == 2 {
					<-parent().Done()
				}
			}}
			rt, h := open(t, cfg)
			receipt, err := h.Inject(t.Context(), "first", ports.InboxEntry{Text: "first"})
			v := view(t, rt)
			if !errors.Is(err, ports.ErrLimit) || receipt.Status != ports.Failed || written.Load() != 2 || !errors.Is(parent().Err(), context.DeadlineExceeded) || v.EstimatedAttempts != 2 || hits.Load() != 0 {
				t.Fatal("wrong fallback result", err, written.Load(), hits.Load())
			}
			if err := rt.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
			checkPermitRestart(t, cfg, v)
			if first.attempts != 1 || hits.Load() != 0 {
				t.Fatal("repeated fallback")
			}
		})
	}
}
