package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

func TestHookToolBoundaries(t *testing.T) {
	for _, mode := range []string{"deadline", "revoked", "error", "panic", "filter", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			cfg, count := approvalConfig(t, "write")
			cfg.Tools[0].Class = ports.NonIdempotent
			clock := &approvalClock{now: time.Unix(1_800_000_000, 0).UTC()}
			cfg.Clock = clock
			var tr hookTrace
			var revoked atomic.Bool
			var deadline time.Time
			var live api.LiveRuntime
			cfg.Policy = func(context.Context, ports.TenantID, ports.SessionID, ports.ToolCall) error {
				if revoked.Load() {
					return ports.ErrDenied
				}
				return nil
			}
			cfg.Tools[0].Execute = func(context.Context, json.RawMessage) (string, error) {
				count.Add(1)
				switch mode {
				case "error":
					return "", errors.New("HIDDEN")
				case "panic":
					panic("HIDDEN")
				}
				return "synthetic", nil
			}
			cfg.Tools[0].FilterOutput = func(context.Context, ports.TenantID, ports.SessionID, ports.ToolCall, string) (string, error) {
				return "", errors.New("HIDDEN")
			}
			cfg.Hooks = []ports.LoopHook{{Observe: tr.observe, PolicyID: "check/v1", Decide: func(ctx context.Context, e ports.HookEvent) (ports.HookDecision, error) {
				if e.Stage == ports.HookToolBefore {
					switch mode {
					case "deadline":
						clock.advance(deadline)()
					case "revoked":
						revoked.Store(true)
					case "cancel":
						if err := live.CancelActive(ctx, session.TenantID, session.SessionID, "stop"); err != nil {
							t.Error("cancel failed", err)
						}
					}
				}
				return ports.HookAllow, nil
			}}}
			rt := runtimeFor(t, cfg)
			live = rt.(api.LiveRuntime)
			a := pause(t, rt)
			deadline = a.Deadline
			c := control(a, "approve", "write", ports.Approve)
			receipt, err := rt.SubmitControl(t.Context(), c)
			v := replay(t, rt)
			closeHooks(t, rt)
			if receipt.Ack != "executed" || len(v.Messages) < 3 || v.Messages[2].ToolCallID != "write" {
				t.Fatal("missing durable approval or result")
			}
			var stages []string
			for _, e := range tr {
				if strings.HasPrefix(string(e.Stage), "tool.") {
					stages = append(stages, string(e.Stage))
				}
			}
			switch mode {
			case "deadline", "revoked", "cancel":
				if mode == "cancel" {
					if !errors.Is(err, context.Canceled) || v.Status != ports.Canceled || len(v.Messages) != 3 {
						t.Fatal("cancel failed", err, v.Status)
					}
				} else if err != nil || v.Status != ports.Completed {
					t.Fatal("pre-entry denial failed", err, v.Status)
				}
				if count.Load() != 0 || v.Messages[2].Content != "denied" || len(v.Unverified) != 0 || strings.Join(stages, " ") != "tool.before tool.blocked" {
					t.Fatal("pre-entry outcome", stages, count.Load())
				}
			default:
				want := "tool.before tool.return"
				if mode == "panic" {
					want = "tool.before"
				}
				if count.Load() != 1 || !errors.Is(err, ports.ErrUnverified) || v.Status != ports.NeedsVerification || len(v.Unverified) != 1 || strings.Join(stages, " ") != want {
					t.Fatal("incorrect unknown result", stages, v.Status, err)
				}
				rt = runtimeFor(t, cfg)
				if submit(t, rt, c) != receipt {
					t.Fatal("approval repeated")
				}
				if _, err := rt.Resume(t.Context(), session.TenantID, session.SessionID); err != nil {
					t.Fatal(err)
				}
				if count.Load() != 1 || len(replay(t, rt).Unverified) != 1 {
					t.Fatal("uncertain effect repeated")
				}
				closeHooks(t, rt)
			}
		})
	}
}

func TestHookReentryAndCancel(t *testing.T) {
	cfg := options(t)
	var nested api.AgentHandle
	var calls atomic.Int32
	entered, release, returned := make(chan struct{}), make(chan struct{}), make(chan struct{})
	cfg.Hooks = []ports.LoopHook{{PolicyID: "single/v1", Decide: func(ctx context.Context, e ports.HookEvent) (ports.HookDecision, error) {
		if calls.Add(1) != 1 {
			return ports.HookDeny, nil
		}
		defer close(returned)
		r, err := nested.Inject(ctx, "nested", ports.InboxEntry{Text: "nested"})
		if !errors.Is(err, ports.ErrDenied) || r.Status != ports.Failed {
			t.Error("reentrant dispatch", err, r.Status)
		}
		close(entered)
		<-release
		return ports.HookAllow, nil
	}}}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	var err error
	nested, err = rt.Create(t.Context(), ports.CreateOptions{TenantID: session.TenantID, SessionID: "nested"})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := h.Inject(t.Context(), "active", ports.InboxEntry{Text: "start"})
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("reentry deadlock")
	}
	defer func() { close(release); <-returned }()
	if _, err = h.Cancel(t.Context(), "stop", ports.CancelOptions{Target: "active"}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal("cancel ignored", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancellation waited for callback")
	}
	v := replay(t, rt)
	if v.Status != ports.Canceled || len(v.Messages) != 1 || v.EstimatedAttempts != 1 || calls.Load() != 1 {
		t.Fatal("late decision permitted a send")
	}
	closeHooks(t, rt)
}

func TestHookConcurrentTools(t *testing.T) {
	cfg, count := approvalConfig(t, "left", "right")
	for i := range cfg.Tools {
		cfg.Tools[i].ParallelSafe = true
	}
	blocked := make(chan struct{}, 2)
	var decisions atomic.Int32
	cfg.Hooks = []ports.LoopHook{{
		Observe: func(_ context.Context, e ports.HookEvent) error {
			if e.Stage == ports.HookToolBlocked {
				blocked <- struct{}{}
			}
			return nil
		},
		PolicyID: "parallel/v1", Decide: func(ctx context.Context, e ports.HookEvent) (ports.HookDecision, error) {
			if e.Stage == ports.HookToolBefore {
				decisions.Add(1)
				select {
				case <-blocked:
				case <-ctx.Done():
					return ports.HookDeny, ctx.Err()
				}
			}
			return ports.HookAllow, nil
		},
	}}
	rt := runtimeFor(t, cfg)
	a := pause(t, rt)
	submit(t, rt, control(a, "both", "", ports.Approve))
	v := replay(t, rt)
	closeHooks(t, rt)
	if decisions.Load() != 1 || count.Load() != 1 || v.Status != ports.Completed || len(v.Messages) != 5 || v.Messages[2].ToolCallID != "left" || v.Messages[3].ToolCallID != "right" || (v.Messages[2].Content == "denied") == (v.Messages[3].Content == "denied") {
		t.Fatal("overlapping decisions or unordered tool group", decisions.Load(), count.Load())
	}
}

func TestHookTimeout(t *testing.T) {
	cfg := options(t)
	var calls atomic.Int32
	release, returned := make(chan struct{}), make(chan struct{})
	cfg.Hooks = []ports.LoopHook{{PolicyID: "stuck/v1", Decide: func(ctx context.Context, _ ports.HookEvent) (ports.HookDecision, error) {
		if calls.Add(1) == 1 {
			defer close(returned)
			<-ctx.Done()
			<-release
		}
		return ports.HookAllow, nil
	}}}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	defer func() {
		close(release)
		if calls.Load() > 0 {
			<-returned
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	for _, id := range []ports.CommandID{"one", "two"} {
		r, err := h.Inject(ctx, id, ports.InboxEntry{Text: "test"})
		if !errors.Is(err, ports.ErrDenied) || r.Status != ports.Failed {
			t.Fatal("stuck callback allowed dispatch", err)
		}
	}
	if calls.Load() != 1 || replay(t, rt).EstimatedAttempts != 2 {
		t.Fatal("unbounded callbacks")
	}
	closeHooks(t, rt)
}
