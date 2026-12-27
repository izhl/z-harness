package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

func discardInput(id, target string) ports.ControlCommand {
	return ports.ControlCommand{TenantID: session.TenantID, SessionID: session.SessionID, ID: ports.CommandID(id), Kind: ports.DiscardQueued, Reference: target}
}

func TestDiscardRequiresSettledWrite(t *testing.T) {
	cfg, effects := approvalConfig(t, "write")
	cfg.Task = ports.TaskPolicy{ID: "check", Check: func(context.Context, []ports.Message) ports.TaskAssessment {
		return ports.TaskAssessment{}
	}}
	cfg.Tools[0].Class = ports.NonIdempotent
	cfg.Tools[0].Execute = func(context.Context, json.RawMessage) (string, error) {
		effects.Add(1)
		return "", errors.New("lost acknowledgement")
	}
	rt := runtimeFor(t, cfg)
	approval := control(pause(t, rt), "allow", "write", ports.Approve)
	ctx := t.Context()
	q, err := rt.(api.LiveRuntime).Queue(ctx, session.TenantID, session.SessionID, "later", ports.InboxEntry{Mode: ports.FollowUp, Text: "later"})
	if err != nil {
		t.Fatal(err)
	}
	discard := discardInput("drop", "later")
	checkBlocked := func() {
		t.Helper()
		v := replay(t, rt)
		if v.DiscardableInput() != "" || v.Receipts[q.ID] != q {
			t.Fatal("exposed a blocked queue")
		}
		if _, err := rt.SubmitControl(ctx, discard); !errors.Is(err, ports.ErrInvalidCommand) || !reflect.DeepEqual(v, replay(t, rt)) {
			t.Fatal("discard bypassed pending review", err)
		}
	}
	checkBlocked()
	closeHooks(t, rt)
	var trace hookTrace
	cfg.Hooks = []ports.LoopHook{{Observe: trace.observe}}
	rt = runtimeFor(t, cfg)
	receipt, err := rt.SubmitControl(ctx, approval)
	if !errors.Is(err, ports.ErrUnverified) || receipt.Ack != "executed" || effects.Load() != 1 {
		t.Fatal("lost write outcome", err)
	}
	checkBlocked()
	closeHooks(t, rt)
	cfg.Hooks = nil
	rt = runtimeFor(t, cfg)
	v := replay(t, rt)
	if len(v.Unverified) != 1 || submit(t, rt, approval) != receipt {
		t.Fatal("lost approval after restart")
	}
	checkBlocked()
	submit(t, rt, ports.ControlCommand{
		TenantID: session.TenantID, SessionID: session.SessionID, ID: "verify", Kind: ports.VerifyOutcome,
		Reference: v.Unverified[0], Conclusion: ports.ConfirmedSuccess, Evidence: "synthetic-counter",
	})
	submit(t, rt, discard)
	after := replay(t, rt)
	if effects.Load() != 1 || after.Status != ports.Interrupted || len(after.Inbox) != 0 || after.Receipts[q.ID].Status != ports.Canceled ||
		after.Receipts["question"] != v.Receipts["question"] || !reflect.DeepEqual(v.Messages, after.Messages) {
		t.Fatal("unknown write repeated or history changed")
	}
}

func TestDiscardRejectsGoalRound(t *testing.T) {
	cfg := options(t)
	cfg.AuthorizeControl = func(context.Context, ports.ControlCommand) error { return nil }
	cfg.Task = ports.TaskPolicy{
		ID: "goal", Goal: ports.GoalLimits{Items: 2, MaxRounds: 2, MaxRoundSteps: 2}, PauseAfterRound: true,
		Check: func(context.Context, []ports.Message) ports.TaskAssessment {
			return ports.TaskAssessment{Missing: []ports.TaskItem{{Number: 2, Kind: "read"}}}
		},
	}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	if _, err := h.Inject(t.Context(), "goal", ports.InboxEntry{Text: "check"}); err != nil {
		t.Fatal(err)
	}
	if err := h.Dispose(t.Context()); err != nil {
		t.Fatal(err)
	}
	v := replay(t, rt)
	target := v.PendingGoalRound()
	if target == "" || v.DiscardableInput() != "" {
		t.Fatal("wrong target for a paused goal")
	}
	c := discardInput("review", string(target))
	if _, err := rt.SubmitControl(t.Context(), c); !errors.Is(err, ports.ErrInvalidCommand) || !reflect.DeepEqual(v, replay(t, rt)) {
		t.Fatal("discard accepted automatic round", err)
	}
	c.Kind = ports.CancelPaused
	submit(t, rt, c)
	if replay(t, rt).Receipts[target].Status != ports.Canceled {
		t.Fatal("lost normal round cancellation")
	}
}

func queueUntilStop(t *testing.T, ctx context.Context, cfg *api.Options, mode string) (ports.ReplayView, *atomic.Int32) {
	t.Helper()
	var sends atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	cfg.Model = modelFunc(func(ctx context.Context, _ json.RawMessage, start func() error) (ports.ModelResponse, error) {
		if err := start(); err != nil {
			return ports.ModelResponse{}, err
		}
		if sends.Add(1) == 1 {
			close(started)
			select {
			case <-release:
				return ports.ModelResponse{}, ports.ErrModelProtocol
			case <-ctx.Done():
				return ports.ModelResponse{}, ctx.Err()
			}
		}
		return ports.ModelResponse{FinishReason: "stop", Content: "done"}, nil
	})

	rt := runtimeFor(t, *cfg)
	h := create(t, rt)
	done := make(chan error, 1)
	go func() {
		_, err := h.Inject(ctx, "first", ports.InboxEntry{Text: "first"})
		done <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("missing first dispatch")
	}
	live := rt.(api.LiveRuntime)
	inputs := []ports.CommandID{"second", "third"}
	if mode == "plain" {
		inputs = inputs[:1]
	}
	for _, id := range inputs {
		input := ports.InboxEntry{Mode: ports.FollowUp, Text: string(id)}
		if mode == "keep" && id == "second" {
			input.Mode = ports.Steering
		}
		if r, err := live.Queue(ctx, session.TenantID, session.SessionID, id, input); err != nil || r.Ack != "accepted" {
			t.Fatal("not queued", err)
		}
	}
	failure := ports.ErrModelProtocol
	if mode == "keep" {
		if _, err := h.Cancel(ctx, "stop", ports.CancelOptions{Target: "first", KeepInbox: true}); err != nil {
			t.Fatal(err)
		}
		failure = context.Canceled
	} else {
		close(release)
	}
	if err := <-done; !errors.Is(err, failure) {
		t.Fatal("unexpected first result", err)
	}
	before := replay(t, rt)
	if len(before.Inbox) != len(inputs) || before.Receipts["first"].Ack != "executed" {
		t.Fatal("missing terminal receipt or queued inputs")
	}
	closeHooks(t, rt)
	return before, &sends
}

func checkDiscardRetries(t *testing.T, ctx context.Context, cfg api.Options, before ports.ReplayView, authorized *atomic.Bool) api.Runtime {
	t.Helper()
	rt := runtimeFor(t, cfg)
	first := discardInput("discard1", "second")
	if _, err := rt.SubmitControl(ctx, first); !errors.Is(err, ports.ErrDenied) {
		t.Fatal("expected authorization denial", err)
	}
	authorized.Store(true)
	if _, err := rt.SubmitControl(ctx, discardInput("skip", "third")); !errors.Is(err, ports.ErrInvalidCommand) {
		t.Fatal("skipped queue head", err)
	}
	type result struct {
		receipt ports.CommandReceipt
		err     error
	}
	results := make(chan result, 2)
	for range 2 {
		go func() {
			r, err := rt.SubmitControl(ctx, first)
			results <- result{r, err}
		}()
	}
	a, b := <-results, <-results
	if a.err != nil || b.err != nil || a.receipt != b.receipt || a.receipt.Ack != "executed" || a.receipt.Status != ports.Completed || a.receipt.Output != "cancel_requested" {
		t.Fatal("discard did not converge", a.err, b.err)
	}
	closeHooks(t, rt)
	rt = runtimeFor(t, cfg)
	authorized.Store(false)
	if r, err := rt.SubmitControl(ctx, first); !errors.Is(err, ports.ErrDenied) || r.ID != "" {
		t.Fatal("receipt delivered after revocation", err)
	}
	authorized.Store(true)
	if got := submit(t, rt, first); got != a.receipt {
		t.Fatal("changed control receipt")
	}
	if _, err := rt.SubmitControl(ctx, discardInput("stale", "second")); !errors.Is(err, ports.ErrInvalidCommand) {
		t.Fatal("reused stale head", err)
	}
	if _, err := rt.SubmitControl(ctx, discardInput("discard1", "third")); !errors.Is(err, ports.ErrCommandConflict) {
		t.Fatal("control changed target", err)
	}
	mid := replay(t, rt)
	if len(mid.Inbox) != 1 || mid.Inbox[0].ID != "third" || mid.Receipts["third"] != before.Receipts["third"] {
		t.Fatal("duplicate touched next command")
	}
	submit(t, rt, discardInput("discard2", "third"))
	return rt
}

func TestDiscardQueued(t *testing.T) {
	for _, mode := range []string{"plain", "task", "goal", "keep"} {
		t.Run(mode, func(t *testing.T) {
			cfg := options(t)
			cfg.Offline = false
			var authorized atomic.Bool
			cfg.AuthorizeControl = func(_ context.Context, c ports.ControlCommand) error {
				if !authorized.Load() {
					return ports.ErrDenied
				}
				return nil
			}
			if mode != "plain" {
				cfg.Task = ports.TaskPolicy{ID: "checked", Check: func(_ context.Context, m []ports.Message) ports.TaskAssessment {
					if len(m) != 1 || m[0].Content != "fresh" {
						t.Error("task evidence crossed boundary")
					}
					return ports.TaskAssessment{}
				}}
				if mode == "goal" {
					cfg.Task.Goal = ports.GoalLimits{Items: 1, MaxRounds: 2, MaxRoundSteps: 2}
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			before, sends := queueUntilStop(t, ctx, &cfg, mode)
			for range 2 {
				rt := runtimeFor(t, cfg)
				h, err := rt.Resume(ctx, session.TenantID, session.SessionID)
				if err != nil {
					t.Fatal(err)
				}
				v := replay(t, rt)
				if !reflect.DeepEqual(v.Inbox, before.Inbox) || !reflect.DeepEqual(v.Receipts, before.Receipts) || sends.Load() != 1 {
					t.Fatal("resume ran queued input")
				}
				r, err := h.Inject(ctx, "fresh", ports.InboxEntry{Text: "fresh"})
				if mode == "plain" {
					if err != nil || r.Status != ports.Completed || rt.(api.LiveRuntime).WaitIdle(ctx, session.TenantID, session.SessionID) != nil {
						t.Fatal("ordinary follow-up failed", err)
					}
					v = replay(t, rt)
					if len(v.Inbox) != 0 || v.Receipts["second"].Status != ports.Completed || sends.Load() != 3 {
						t.Fatal("ordinary queue changed")
					}
					return
				}
				if v.DiscardableInput() != "second" {
					t.Fatal("wrong discard target")
				}
				if !errors.Is(err, ports.ErrBusy) {
					t.Fatal("new command bypassed queue", err)
				}
				closeHooks(t, rt)
			}
			rt := checkDiscardRetries(t, ctx, cfg, before, &authorized)
			after := replay(t, rt)
			if len(after.Inbox) != 0 || after.Receipts["first"] != before.Receipts["first"] || after.Status != before.Status ||
				!reflect.DeepEqual(before.Task, after.Task) || after.ChargedTokens != before.ChargedTokens || sends.Load() != 1 {
				t.Fatal("discard changed failed task")
			}
			h, err := rt.Resume(ctx, session.TenantID, session.SessionID)
			if err != nil {
				t.Fatal(err)
			}
			for _, q := range before.Inbox {
				r, err := h.Inject(ctx, q.ID, q.Entry)
				if err != nil || r != after.Receipts[q.ID] || r.Ack != "executed" || r.Status != ports.Canceled {
					t.Fatal("lost final queued receipt", err)
				}
			}
			r, err := h.Inject(ctx, "fresh", ports.InboxEntry{Text: "fresh"})
			v := replay(t, rt)
			if err != nil || r.Status != ports.Completed || v.Task.ID != "fresh" || v.Task.Steps != 1 || v.Task.Start != len(before.Messages) || sends.Load() != 2 ||
				mode == "goal" && (len(v.PastGoals) != 1 || !reflect.DeepEqual(v.PastGoals[0], *before.Task)) {
				t.Fatal("could not start isolated task", err)
			}
		})
	}
}
