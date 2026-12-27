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

// Queue while the final policy check holds a committed read intent. A
// failing observer must neither permit entry nor disturb the next task.
func TestQueueObservedTool(t *testing.T) {
	for _, mode := range []string{"off", "error", "panic"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			var checks, calls, blocked, returned atomic.Int32
			atEntry, release := make(chan struct{}), make(chan struct{})
			m := &contextModel{respond: func(n int, _ ports.ModelRequest) (ports.ModelResponse, error) {
				if n == 1 || n == 3 {
					return callContext("lookup", "{}"), nil
				}
				return contextDone(), nil
			}}
			cfg := contextSetup(t, m)
			cfg.Tools[0].Execute = func(context.Context, json.RawMessage) (string, error) {
				calls.Add(1)
				return "found", nil
			}
			cfg.Policy = func(ctx context.Context, _ ports.TenantID, _ ports.SessionID, _ ports.ToolCall) error {
				if checks.Add(1) == 3 {
					close(atEntry)
					select {
					case <-release:
						return ports.ErrDenied
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return nil
			}
			cfg.Task = ports.TaskPolicy{ID: "lookup/v1", Goal: ports.GoalLimits{Items: 1, MaxRounds: 2, MaxRoundSteps: 3}, Check: func(_ context.Context, m []ports.Message) ports.TaskAssessment {
				if len(m) == 3 && m[2].Content == "found" {
					return ports.TaskAssessment{}
				}
				return ports.TaskAssessment{Missing: []ports.TaskItem{{Number: 1, Kind: "read"}}}
			}}
			if mode != "off" {
				cfg.Hooks = []ports.LoopHook{{Observe: func(_ context.Context, e ports.HookEvent) error {
					switch e.Stage {
					case ports.HookToolBlocked:
						if e.Code != "denied" {
							t.Error("incorrect blocked reason")
						}
						blocked.Add(1)
					case ports.HookToolReturn:
						returned.Add(1)
					}
					if mode == "panic" {
						panic("observer unavailable")
					}
					return errors.New("observer unavailable")
				}}}
			}
			rt := runtimeFor(t, cfg).(api.LiveRuntime)
			h := create(t, rt)
			done := make(chan error, 1)
			go func() { _, err := h.Inject(ctx, "first", ports.InboxEntry{Text: "lookup"}); done <- err }()
			select {
			case <-atEntry:
			case err := <-done:
				t.Fatal("missed final check", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			entry := ports.InboxEntry{Mode: ports.FollowUp, Text: "again"}
			queue := func(r api.LiveRuntime, e ports.InboxEntry) (ports.CommandReceipt, error) {
				return r.Queue(ctx, session.TenantID, session.SessionID, "second", e)
			}
			accepted, err := queue(rt, entry)
			retry, again := queue(rt, entry)
			close(release)
			if err != nil || again != nil || accepted.Ack != "accepted" || retry != accepted {
				t.Fatal("queue retry", err, again)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if err := rt.WaitIdle(ctx, session.TenantID, session.SessionID); err != nil {
				t.Fatal(err)
			}
			if err := h.Dispose(ctx); err != nil {
				t.Fatal(err)
			}
			before := replay(t, rt)
			closeHooks(t, rt)
			if mode != "off" && (blocked.Load() != 1 || returned.Load() != 1) {
				t.Fatal("wrong observations", blocked.Load(), returned.Load())
			}
			cfg.Hooks = nil
			reader := runtimeFor(t, cfg).(api.LiveRuntime)
			receipt, err := queue(reader, entry)
			entry.Text = "other"
			_, conflict := queue(reader, entry)
			if err != nil || receipt != before.Receipts["second"] || receipt.Ack != "executed" || !errors.Is(conflict, ports.ErrCommandConflict) ||
				!reflect.DeepEqual(before, replay(t, reader)) || len(before.Inbox) != 0 || len(before.TaskHistory) != 2 || len(before.PastTasks) != 1 ||
				before.PastTasks[0].Reason != "follow_up_queued" || before.TaskHistory[1].Reason != "satisfied" || len(m.requests) != 4 || calls.Load() != 1 ||
				len(before.Messages) != 8 || before.Messages[2].Content != "denied" || before.Messages[6].Content != "found" {
				t.Fatal("queue, observer or handoff changed execution", err, conflict, len(m.requests), calls.Load(), len(before.Messages))
			}
		})
	}
}
