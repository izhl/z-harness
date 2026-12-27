package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

func TestObserveToolOutcome(t *testing.T) {
	for _, kind := range []string{"read", "write"} {
		for _, mode := range []string{"timeout", "cancel", "deny", "lost", "allow", "veto"} {
			observers := []string{"off", "on"}
			if mode == "timeout" {
				observers = append(observers, "error", "panic")
			}
			for _, observer := range observers {
				t.Run(kind+"/"+mode+"/"+observer, func(t *testing.T) {
					checkToolOutcome(t, kind, mode, observer)
				})
			}
		}
	}
}

func checkToolOutcome(t *testing.T, kind, mode, observer string) {
	cfg, entered := approvalConfig(t, kind)
	spec := &cfg.Tools[0]
	spec.RequiresApproval = false
	// Planning and dispatch precede the registry check. Approval adds a recheck.
	last := int32(3)
	if kind == "write" {
		spec.Class = ports.NonIdempotent
		last = 4
	}
	if mode == "timeout" {
		spec.Timeout = 50 * time.Millisecond
	}
	if mode == "lost" {
		spec.Execute = func(context.Context, json.RawMessage) (string, error) {
			entered.Add(1)
			return "", errors.New("result lost")
		}
	}
	var checks, sends atomic.Int32
	var live api.LiveRuntime
	cfg.Policy = func(ctx context.Context, _ ports.TenantID, _ ports.SessionID, _ ports.ToolCall) error {
		if checks.Add(1) == last {
			switch mode {
			case "timeout":
				<-ctx.Done()
			case "cancel":
				if err := live.CancelActive(t.Context(), session.TenantID, session.SessionID, "stop"); err != nil {
					t.Error(err)
				}
			case "deny":
				return ports.ErrDenied
			}
		}
		return nil
	}
	model := cfg.Model
	cfg.Model = modelFunc(func(ctx context.Context, b json.RawMessage, start func() error) (ports.ModelResponse, error) {
		sends.Add(1)
		return model.Send(ctx, b, start)
	})
	if mode == "allow" || mode == "veto" {
		cfg.Hooks = []ports.LoopHook{{PolicyID: "gate", Decide: func(_ context.Context, e ports.HookEvent) (ports.HookDecision, error) {
			if e.Stage == ports.HookToolBefore && mode == "veto" {
				return ports.HookDeny, nil
			}
			return ports.HookAllow, nil
		}}}
	}
	rules := cfg.Hooks
	var trace hookTrace
	observe := ports.LoopHook{Observe: func(_ context.Context, e ports.HookEvent) error {
		trace = append(trace, e)
		switch observer {
		case "error":
			return errors.New("observer failed")
		case "panic":
			panic("observer failed")
		}
		return nil
	}}
	if observer != "off" {
		cfg.Hooks = append(rules, observe)
	}
	rt := runtimeFor(t, cfg)
	live = rt.(api.LiveRuntime)
	var cmd ports.ControlCommand
	var receipt ports.CommandReceipt
	var err error
	if kind == "write" {
		cmd = control(pause(t, rt), "yes", "write", ports.Approve)
		receipt, err = rt.SubmitControl(t.Context(), cmd)
	} else {
		h := create(t, rt)
		receipt, err = h.Inject(t.Context(), "question", ports.InboxEntry{Text: "read"})
		if e := h.Dispose(t.Context()); e != nil {
			t.Fatal(e)
		}
	}
	v := replay(t, rt)
	page, pageErr := live.Progress(t.Context(), session.TenantID, session.SessionID, 0)
	closeHooks(t, rt)
	var codes []string
	for _, e := range page.Events {
		if e.Type == "tool/result-committed" {
			codes = append(codes, e.Code)
		}
	}
	if pageErr != nil || len(v.Messages) < 3 || v.Messages[2].ToolCallID != kind || receipt.Ack != "executed" || v.Receipts[receipt.ID] != receipt {
		t.Fatal("missing result or receipt", pageErr)
	}
	var wantErr error
	status, content, code := ports.Completed, "tool_failed", "recorded"
	calls, requests, pending := int32(0), int32(2), 0
	switch mode {
	case "allow":
		calls, content = 1, kind
	case "deny", "veto":
		content, code = "denied", "TOOL_POLICY_BLOCKED"
		if mode == "veto" {
			last--
		}
	default:
		if mode == "lost" {
			calls = 1
		}
		if kind == "write" {
			status, content, code = ports.NeedsVerification, "outcome_unknown", "TOOL_OUTCOME_UNKNOWN"
			requests, pending, wantErr = 1, 1, ports.ErrUnverified
		}
		if mode == "cancel" {
			requests, wantErr = 1, context.Canceled
			if kind == "read" {
				status = ports.Canceled
			}
		}
	}
	t.Logf("checks=%d entered=%d commits=%v status=%s pending=%d sends=%d error=%v", checks.Load(), entered.Load(), codes, v.Status, len(v.Unverified), sends.Load(), err != nil)
	if !errors.Is(err, wantErr) || checks.Load() != last || entered.Load() != calls || sends.Load() != requests ||
		len(v.Unverified) != pending || v.Status != status || v.Receipts["question"].Status != status ||
		v.Messages[2].Content != content || !slices.Equal(codes, []string{code}) || kind == "write" && receipt.Status != ports.Completed {
		t.Fatal("execution semantics changed", err)
	}
	if observer != "off" {
		var blocked, returned int32
		wantCode := map[string]string{"timeout": "deadline_exceeded", "cancel": "canceled", "deny": "denied", "veto": "hook_denied"}[mode]
		for _, e := range trace {
			switch e.Stage {
			case ports.HookToolBlocked:
				blocked++
				if e.Code != wantCode {
					t.Fatal("wrong entry diagnostic", e.Code)
				}
			case ports.HookToolReturn:
				returned++
			}
		}
		if blocked != 1-calls || returned != calls {
			t.Fatal("wrong invocation trace", blocked, returned)
		}
	}
	cfg.Hooks = rules
	if observer == "off" {
		cfg.Hooks = append(rules, observe)
	}
	rt = runtimeFor(t, cfg)
	if !reflect.DeepEqual(v, replay(t, rt)) {
		t.Fatal("changed replay")
	}
	if kind == "write" && submit(t, rt, cmd) != receipt {
		t.Fatal("approval changed")
	}
	if _, err := rt.Resume(t.Context(), session.TenantID, session.SessionID); err != nil {
		t.Fatal(err)
	}
	after := replay(t, rt)
	closeHooks(t, rt)
	if after.LastSeq != v.LastSeq+1 {
		t.Fatal("resume appended more than lease acquisition")
	}
	after.LastSeq = v.LastSeq
	if !reflect.DeepEqual(v, after) || entered.Load() != calls || sends.Load() != requests || checks.Load() != last {
		t.Fatal("restart repeated work")
	}
}

func TestObserveParallelPolicy(t *testing.T) {
	for _, mode := range []string{"off", "on"} {
		t.Run(mode, func(t *testing.T) {
			cfg, entered := approvalConfig(t, "slow", "fast")
			for i := range cfg.Tools {
				cfg.Tools[i].RequiresApproval = false
				cfg.Tools[i].ParallelSafe = true
			}
			cfg.Tools[0].Timeout = 250 * time.Millisecond
			var slow atomic.Int32
			gate := make(chan struct{})
			cfg.Policy = func(ctx context.Context, _ ports.TenantID, _ ports.SessionID, c ports.ToolCall) error {
				if c.Name == "slow" && slow.Add(1) == 3 {
					close(gate)
					<-ctx.Done()
				}
				return nil
			}
			cfg.Tools[1].Execute = func(ctx context.Context, _ json.RawMessage) (string, error) {
				select {
				case <-gate:
				case <-ctx.Done():
					return "", ctx.Err()
				}
				entered.Add(1)
				return "ok", nil
			}
			var trace hookTrace
			if mode == "on" {
				cfg.Hooks = []ports.LoopHook{{Observe: trace.observe}}
			}
			rt := runtimeFor(t, cfg)
			r, err := create(t, rt).Inject(t.Context(), "question", ports.InboxEntry{Text: "pair"})
			v := replay(t, rt)
			closeHooks(t, rt)
			if err != nil || r.Status != ports.Completed || entered.Load() != 1 || len(v.Messages) != 5 ||
				v.Messages[2].ToolCallID != "slow" || v.Messages[2].Content != "tool_failed" || v.Messages[3].ToolCallID != "fast" || v.Messages[3].Content != "ok" {
				t.Fatal("parallel results changed", err)
			}
		})
	}
}
