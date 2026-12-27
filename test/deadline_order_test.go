package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

func deadlineTask() ports.TaskPolicy {
	return ports.TaskPolicy{ID: "timer", Goal: ports.GoalLimits{Items: 1, MaxRounds: 2, MaxRoundSteps: 2},
		Check: func(context.Context, []ports.Message) ports.TaskAssessment { return ports.TaskAssessment{} }}
}

// The second signal is released only after the first timer has fired.
// A late cancel ends the turn, but cannot change the settled attempt.
func TestAttemptTimerOrder(t *testing.T) {
	for _, mode := range []string{"parent", "task", "clock", "cancel", "deadline_cancel", "before_cancel", "cancel_first"} {
		t.Run(mode, func(t *testing.T) {
			checkTimerOrder(t, mode)
		})
	}
}

func checkTimerOrder(t *testing.T, mode string) {
	cfg, _ := approvalConfig(t, "unused")
	cfg.Task = deadlineTask()
	if mode == "task" {
		cfg.Task.Goal = ports.GoalLimits{}
	}
	cfg.MaxTurnDuration = time.Second
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		hits.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\n")
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
			t.Error("client stayed connected")
		}
	}))
	defer server.Close()
	var live api.LiveRuntime
	cancel := func() {
		if err := live.CancelActive(t.Context(), session.TenantID, session.SessionID, "cancel"); err != nil {
			t.Error(err)
		}
	}
	var request context.Context
	var tr hookTrace
	cfg.Hooks = []ports.LoopHook{{Observe: tr.observe}}
	cfg.Model = nil
	cfg.HTTP = &ports.HTTPOptions{Endpoint: server.URL + "/chat", Model: "local", Stream: true, Timeout: 300 * time.Millisecond,
		APIKey: func(ctx context.Context) (string, error) {
			request = ctx
			if mode == "before_cancel" {
				<-ctx.Done()
				if ctx.Err() != context.DeadlineExceeded {
					t.Error("request did not expire")
				}
				cancel()
			}
			return "synthetic", nil
		}}
	clock := &approvalClock{now: time.Unix(1800000000, 0)}
	if mode == "clock" {
		cfg.Clock = clock
	}
	var filtered atomic.Bool
	cfg.FilterFrame = func(parent context.Context, s string) (string, error) {
		filtered.Store(true)
		if mode == "cancel_first" {
			cancel()
			if request.Err() != context.Canceled {
				t.Error("cancel did not win")
			}
			return s, nil
		}
		<-request.Done()
		if request.Err() != context.DeadlineExceeded || parent.Err() != nil {
			t.Error("wrong timer order")
		}
		switch mode {
		case "parent", "task":
			<-parent.Done()
		case "clock":
			clock.advance(clock.Now().Add(cfg.MaxTurnDuration))()
		case "cancel":
			cancel()
		}
		return s, nil
	}
	reason, wantErr := "request_timeout", context.DeadlineExceeded
	if mode == "deadline_cancel" {
		cfg.HTTP, cfg.FilterFrame = nil, nil
		cfg.MaxTurnDuration = 300 * time.Millisecond
		cfg.Model = modelFunc(func(ctx context.Context, _ json.RawMessage, _ func() error) (ports.ModelResponse, error) {
			hits.Add(1)
			<-ctx.Done()
			if ctx.Err() != context.DeadlineExceeded {
				t.Error("outer deadline did not win")
			}
			cancel()
			return ports.ModelResponse{}, ctx.Err()
		})
		reason, wantErr = "deadline", ports.ErrLimit
	}
	if mode == "cancel_first" {
		reason, wantErr = "canceled", context.Canceled
	}
	rt := runtimeFor(t, cfg)
	live = rt.(api.LiveRuntime)
	h := create(t, rt)
	receipt, err := h.Inject(t.Context(), "q", ports.InboxEntry{Text: "read"})
	v := replay(t, rt)
	closeHooks(t, rt)
	if !errors.Is(err, wantErr) || errors.Is(err, ports.ErrLimit) != (wantErr == ports.ErrLimit) || errors.Is(err, context.DeadlineExceeded) != (wantErr == context.DeadlineExceeded) || len(v.Task.Attempts) != 1 {
		t.Fatalf("error=%v status=%s attempts=%v", err, v.Status, v.Task.Attempts)
	}
	status, failure := ports.Failed, reason
	if mode != "parent" && mode != "task" && mode != "clock" {
		status, failure = ports.Canceled, "canceled"
		if c := v.Receipts["cancel"]; c.Ack != "executed" || c.Output != "cancel_requested" {
			t.Fatal("cancel receipt", c)
		}
	}
	sent := mode != "before_cancel"
	frame := sent && mode != "deadline_cancel"
	a := v.Task.Attempts[0]
	if mode != "task" && (!a.Settled || a.ResponseStarted != frame || a.Charged != v.ChargedTokens) {
		t.Fatal("goal settlement", a)
	}
	if v.Status != status || v.Task.Failure != failure || receipt != v.Receipts["q"] || receipt.Status != status || receipt.Ack != "executed" ||
		a.Dispatched != sent || filtered.Load() != frame || a.Outcome != reason || a.Estimated != v.ChargedTokens ||
		sent && (hits.Load() != 1 || v.ChargedTokens != a.Reserved || v.EstimatedAttempts != 1) ||
		!sent && (hits.Load() != 0 || v.ChargedTokens != 0 || v.EstimatedAttempts != 0) {
		t.Errorf("status=%s failure=%s receipt=%+v attempt=%+v hits=%d", v.Status, v.Task.Failure, receipt, a, hits.Load())
	}
	var ended []string
	for _, e := range tr {
		if e.Stage == ports.HookAttemptEnd {
			ended = append(ended, e.Code)
		}
	}
	if len(ended) != 1 || ended[0] != reason {
		t.Errorf("attempt.end %v", ended)
	}
	for i := 0; i < 2; i++ {
		rt = runtimeFor(t, cfg)
		if _, e := rt.Resume(t.Context(), session.TenantID, session.SessionID); e != nil {
			t.Fatal(e)
		}
		after := replay(t, rt)
		closeHooks(t, rt)
		if !reflect.DeepEqual(v.Task, after.Task) || !reflect.DeepEqual(v.Receipts, after.Receipts) || after.Status != status ||
			after.ChargedTokens != v.ChargedTokens || after.EstimatedAttempts != v.EstimatedAttempts || hits.Load() > 1 || !sent && hits.Load() != 0 {
			t.Fatal("changed on resume")
		}
	}
}

func TestToolTaskDeadline(t *testing.T) {
	for _, mode := range []string{"commit", "hook", "policy", "stop", "open"} {
		t.Run(mode, func(t *testing.T) {
			cfg, entered := approvalConfig(t, "read")
			cfg.Tools[0].RequiresApproval = false
			cfg.MaxTurnDuration = time.Minute
			cfg.Task = deadlineTask()
			clock := &approvalClock{now: time.Unix(1800000000, 0)}
			cfg.Clock = clock
			end := clock.Now().Add(cfg.MaxTurnDuration)
			var dispatched atomic.Bool
			cfg.Observer = contextObserver(func(o ports.Observation) {
				if o.Type == "assistant/message-committed" && (mode == "commit" || mode == "stop") {
					clock.advance(end)()
				}
				if o.Type == "tool/dispatch-recorded" {
					dispatched.Store(true)
				}
			})
			cfg.Policy = func(context.Context, ports.TenantID, ports.SessionID, ports.ToolCall) error {
				if dispatched.Load() && mode == "policy" {
					clock.advance(end)()
				}
				return nil
			}
			var tr hookTrace
			cfg.Hooks = []ports.LoopHook{{Observe: tr.observe, PolicyID: "gate", Decide: func(_ context.Context, e ports.HookEvent) (ports.HookDecision, error) {
				if mode == "hook" && e.Stage == ports.HookToolBefore {
					clock.advance(end)()
				}
				return ports.HookAllow, nil
			}}}
			model := cfg.Model
			var sends atomic.Int32
			cfg.Model = modelFunc(func(ctx context.Context, b json.RawMessage, start func() error) (ports.ModelResponse, error) {
				sends.Add(1)
				out, err := model.Send(ctx, b, start)
				if mode == "stop" {
					out = ports.ModelResponse{FinishReason: "stop", Content: "done"}
				}
				out.Usage = ports.Usage{InputTokens: 4, OutputTokens: 3}
				return out, err
			})
			rt := runtimeFor(t, cfg)
			_, err := create(t, rt).Inject(t.Context(), "q", ports.InboxEntry{Text: "read"})
			v := replay(t, rt)
			closeHooks(t, rt)
			if len(v.Task.Attempts) == 0 || v.Task.Attempts[0].Outcome != "succeeded" || v.Task.Attempts[0].Charged != 7 {
				t.Fatal("lost success", v.Task.Attempts, err)
			}
			if mode == "stop" || mode == "open" {
				if err != nil || v.Status != ports.Completed || (entered.Load() == 1) != (mode == "open") {
					t.Fatal(v.Status, err, entered.Load())
				}
				return
			}
			if !errors.Is(err, ports.ErrLimit) || v.Task.Failure != "deadline" || v.Status != ports.Failed || entered.Load() != 0 || sends.Load() != 1 || v.ChargedTokens != 7 || dispatched.Load() != (mode != "commit") {
				t.Errorf("entries=%d dispatch=%t sends=%d reason=%s error=%v", entered.Load(), dispatched.Load(), sends.Load(), v.Task.Failure, err)
			}
			if dispatched.Load() {
				var code string
				for _, e := range tr {
					if e.Stage == ports.HookToolBlocked {
						code = e.Code
					}
				}
				if code != "deadline_exceeded" {
					t.Errorf("tool.blocked=%q", code)
				}
			}
		})
	}
}

func TestHookTimerPriority(t *testing.T) {
	for _, mode := range []string{"request", "parent", "clock", "cancel", "deny", "hook"} {
		t.Run(mode, func(t *testing.T) {
			cfg, _ := approvalConfig(t, "unused")
			var hits atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
			defer server.Close()
			cfg.Model = nil
			cfg.MaxTurnDuration = 8 * time.Second
			cfg.Task = deadlineTask()
			cfg.HTTP = &ports.HTTPOptions{Endpoint: server.URL + "/chat", Model: "local", Timeout: 3 * time.Second}
			reason, code, want := "policy_blocked", "denied", ports.ErrDenied
			clock := &approvalClock{now: time.Unix(1800000000, 0)}
			switch mode {
			case "request":
				cfg.HTTP.Timeout = 150 * time.Millisecond
				reason, code, want = "request_timeout", "deadline_exceeded", context.DeadlineExceeded
			case "parent":
				cfg.MaxTurnDuration = 300 * time.Millisecond
				reason, code, want = "deadline", "deadline_exceeded", ports.ErrLimit
			case "clock":
				cfg.Clock = clock
				reason, code, want = "deadline", "deadline_exceeded", ports.ErrLimit
			case "cancel":
				reason, code, want = "canceled", "canceled", context.Canceled
			case "hook":
				code = "deadline_exceeded"
			}
			var live api.LiveRuntime
			var tr hookTrace
			began := make(chan struct{})
			cfg.Hooks = []ports.LoopHook{{Observe: tr.observe, PolicyID: "gate", Decide: func(ctx context.Context, e ports.HookEvent) (ports.HookDecision, error) {
				close(began)
				switch mode {
				case "deny":
					return ports.HookDeny, nil
				case "clock":
					clock.advance(clock.Now().Add(cfg.MaxTurnDuration))()
				default:
					<-ctx.Done()
				}
				return ports.HookAllow, nil
			}}}
			rt := runtimeFor(t, cfg)
			live = rt.(api.LiveRuntime)
			h := create(t, rt)
			result := make(chan error, 1)
			go func() { _, err := h.Inject(t.Context(), "q", ports.InboxEntry{Text: "read"}); result <- err }()
			select {
			case <-began:
			case err := <-result:
				t.Fatal("no hook", err)
			case <-time.After(5 * time.Second):
				t.Fatal("stalled")
			}
			if mode == "cancel" {
				if err := live.CancelActive(t.Context(), session.TenantID, session.SessionID, "cancel"); err != nil {
					t.Fatal(err)
				}
			}
			err := <-result
			v := replay(t, rt)
			closeHooks(t, rt)
			tr.stages(t, "turn.start step.start attempt.start model.before model.blocked attempt.end step.end turn.end")
			a := v.Task.Attempts[0]
			if hits.Load() != 0 || tr[4].Code != code || tr[5].Code != reason || !errors.Is(err, want) || a.Outcome != reason || v.Task.Failure != reason || !a.Dispatched || a.ResponseStarted || a.Charged != a.Reserved || v.EstimatedAttempts != 1 {
				t.Fatalf("hits=%d code=%s attempt=%s failure=%s err=%v", hits.Load(), tr[4].Code, a.Outcome, v.Task.Failure, err)
			}
		})
	}
}
