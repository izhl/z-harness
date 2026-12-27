package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

func TestIdleInput(t *testing.T) {
	for _, mode := range []string{"task", "goal", "plain"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			cfg := options(t)
			var calls atomic.Int32
			entered, release := make(chan struct{}), make(chan struct{})
			cfg.Offline = false
			cfg.Model = modelFunc(func(ctx context.Context, _ json.RawMessage, start func() error) (ports.ModelResponse, error) {
				if calls.Add(1) == 3 && mode != "plain" {
					close(entered)
					select {
					case <-release:
					case <-ctx.Done():
						return ports.ModelResponse{}, ctx.Err()
					}
				}
				return ports.ModelResponse{Content: "done", FinishReason: "stop"}, start()
			})
			if mode != "plain" {
				cfg.Task = ports.TaskPolicy{ID: "check", Check: func(context.Context, []ports.Message) ports.TaskAssessment { return ports.TaskAssessment{} }}
				if mode == "goal" {
					cfg.Task.Goal = ports.GoalLimits{Items: 1, MaxRounds: 2, MaxRoundSteps: 4}
				}
			}
			rt := runtimeFor(t, cfg).(api.LiveRuntime)
			h := create(t, rt)
			inject := func(id ports.CommandID, entry ports.InboxEntry, want error) ports.CommandReceipt {
				t.Helper()
				receipt, err := h.Inject(ctx, id, entry)
				if !errors.Is(err, want) || want != nil && receipt != (ports.CommandReceipt{}) {
					t.Fatalf("inject %s: ack=%s err=%v", id, receipt.Ack, err)
				}
				return receipt
			}
			before := replay(t, rt)
			if before.AwaitingFirstTask != (mode != "plain") || before.Task != nil {
				t.Fatal("wrong session type before first claim")
			}
			for _, m := range []ports.InputMode{ports.Steering, ports.FollowUp} {
				id := ports.CommandID(m)
				entry := ports.InboxEntry{Text: string(m), Mode: m}
				if _, err := rt.Queue(ctx, session.TenantID, session.SessionID, id, entry); !errors.Is(err, ports.ErrBusy) {
					t.Fatal("idle queue", err)
				}
				if mode == "plain" {
					if inject(id, entry, nil).Ack != "accepted" || replay(t, rt).DiscardableInput() != "" {
						t.Fatal("ordinary inbox changed")
					}
				} else {
					inject(id, entry, ports.ErrBusy)
					path := filepath.Join(cfg.DataDir, "sessions", string(session.TenantID), ".commands")
					if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
						t.Fatal("early rejection must leave the command index absent", err)
					}
					if !reflect.DeepEqual(before, replay(t, rt)) {
						t.Fatal("early input mutated history")
					}
				}
			}
			first := ports.InboxEntry{Text: "first"}
			receipt := inject("first", first, nil)
			if err := rt.WaitIdle(ctx, session.TenantID, session.SessionID); err != nil {
				t.Fatal(err)
			}
			v := replay(t, rt)
			if receipt.Status != ports.Completed || len(v.Inbox) != 0 || v.ChargedTokens <= 0 || v.AwaitingFirstTask {
				t.Fatal("ordinary turn did not drain")
			}
			if mode == "plain" {
				if calls.Load() != 3 || v.Receipts["steering"].Ack != "executed" || v.Receipts["follow_up"].Ack != "executed" {
					t.Fatal("ordinary input lost")
				}
				return
			}
			if calls.Load() != 1 || inject("first", first, nil) != receipt {
				t.Fatal("initial receipt lost")
			}
			inject("first", ports.InboxEntry{Text: "changed", Mode: ports.Steering}, ports.ErrCommandConflict)
			inject("steering", ports.InboxEntry{Text: "now", Mode: ports.Steering}, ports.ErrBusy)
			if !reflect.DeepEqual(v, replay(t, rt)) {
				t.Fatal("idle rejection wrote an event")
			}
			// A direct follow-up after completion is an independent user task.
			second := ports.InboxEntry{Mode: ports.FollowUp, Text: "second"}
			if inject("second", second, nil).Status != ports.Completed {
				t.Fatal("follow-up blocked")
			}
			finished := make(chan error, 1)
			go func() {
				_, err := h.Inject(ctx, "third", ports.InboxEntry{Text: "third"})
				finished <- err
			}()
			select {
			case <-entered:
			case err := <-finished:
				t.Fatal("missing third task", err)
			}
			steer := ports.InboxEntry{Text: "during", Mode: ports.Steering}
			accepted := inject("steering", steer, nil)
			if accepted.Ack != "accepted" || inject("steering", steer, nil) != accepted || inject("fourth", ports.InboxEntry{Text: "fourth", Mode: ports.FollowUp}, nil).Ack != "accepted" {
				t.Fatal("missing in-flight input")
			}
			close(release)
			if err := <-finished; err != nil {
				t.Fatal(err)
			}
			if err := rt.WaitIdle(ctx, session.TenantID, session.SessionID); err != nil {
				t.Fatal(err)
			}
			last := replay(t, rt)
			inject("late", steer, ports.ErrBusy)
			inject("steering", ports.InboxEntry{Text: "changed", Mode: ports.Steering}, ports.ErrCommandConflict)
			if got := inject("steering", steer, nil); got.Ack != "executed" || got != last.Receipts["steering"] || !reflect.DeepEqual(last, replay(t, rt)) || calls.Load() != 5 || len(last.PastTasks) != 3 || last.Task.ID != "fourth" || last.Task.Start != 8 || last.Task.ToolDispatches != 0 || len(last.Inbox) != 0 {
				t.Fatal("late steering crossed task boundary")
			}
			if err := h.Dispose(ctx); err != nil {
				t.Fatal(err)
			}
			inject("second", second, ports.ErrClosed)
			last.LastSeq++ // The initial writer released its lease.
			if !reflect.DeepEqual(last, replay(t, rt)) {
				t.Fatal("dispose changed the completed task")
			}
			if err := rt.Close(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := rt.Queue(ctx, session.TenantID, session.SessionID, "second", second); !errors.Is(err, ports.ErrClosed) {
				t.Fatal("closed queue", err)
			}
			for range 2 {
				rt = runtimeFor(t, cfg).(api.LiveRuntime)
				var err error
				h, err = rt.Resume(ctx, session.TenantID, session.SessionID)
				if err != nil {
					t.Fatal(err)
				}
				if inject("second", second, nil) != last.Receipts["second"] {
					t.Fatal("lost follow-up")
				}
				if err := h.Dispose(ctx); err != nil {
					t.Fatal(err)
				}
				last.LastSeq += 2
				if !reflect.DeepEqual(last, replay(t, rt)) || calls.Load() != 5 {
					t.Fatal("recovery changed task")
				}
				if err := rt.Close(ctx); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestPausedInputHandoff(t *testing.T) {
	ctx := t.Context()
	cfg, tools := approvalConfig(t, "read")
	cfg.Task = ports.TaskPolicy{ID: "check", Check: func(context.Context, []ports.Message) ports.TaskAssessment { return ports.TaskAssessment{} }}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	if got, err := h.Inject(ctx, "question", ports.InboxEntry{Text: "review"}); err != nil || got.Status != ports.Paused {
		t.Fatal("missing pause", err)
	}
	entry := ports.InboxEntry{Text: "next", Mode: ports.FollowUp}
	receipt, err := h.Inject(ctx, "later", entry)
	if err != nil || receipt.Ack != "accepted" {
		t.Fatal("legal paused input refused", err)
	}
	before := replay(t, rt)
	got, retry := h.Inject(ctx, "later", entry)
	_, conflict := h.Inject(ctx, "later", ports.InboxEntry{Mode: ports.Steering, Text: "other"})
	if retry != nil || got != receipt || !errors.Is(conflict, ports.ErrCommandConflict) || !reflect.DeepEqual(before, replay(t, rt)) {
		t.Error("retry changed the paused session", retry, conflict)
	}
	submit(t, rt, control(before.Pending, "allow", "read", ports.Approve))
	after := replay(t, rt)
	if after.Pending == nil || after.Pending.Reference == before.Pending.Reference || tools.Load() != 1 {
		t.Fatal("missing second approval")
	}
	if _, err := h.Inject(ctx, "stale", entry); !errors.Is(err, ports.ErrClosed) || !reflect.DeepEqual(after, replay(t, rt)) {
		t.Fatal("old handle entered a different paused turn", err)
	}
}
