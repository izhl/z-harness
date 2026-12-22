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
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/sessionlog/jsonl"
)

// 通过真实持久化和正式 Driver 路径验证多调用审批。每个工具只声明一次。
func approvalConfig(t *testing.T, names ...string) (api.Options, *atomic.Int32) {
	t.Helper()
	cfg := options(t)
	log, err := jsonl.New(cfg.DataDir, cfg.KeyDir)
	if err != nil {
		t.Fatal(err)
	}
	cfg.DataDir, cfg.KeyDir, cfg.Offline, cfg.Log = "", "", false, log
	cfg.AuthorizeControl = func(context.Context, ports.ControlCommand) error { return nil }
	cfg.Policy = func(context.Context, ports.TenantID, ports.SessionID, ports.ToolCall) error { return nil }
	var calls []ports.ToolCall
	count := new(atomic.Int32)
	for _, name := range names {
		calls = append(calls, ports.ToolCall{ID: name, Name: name, Arguments: json.RawMessage(`{"n":7}`)})
		cfg.Tools = append(cfg.Tools, ports.ToolSpec{
			Definition: ports.ToolDefinition{Name: name, Schema: json.RawMessage(`{"type":"object","properties":{"n":{"type":"integer"}},"additionalProperties":false}`)},
			Class:      ports.ReadOnly, RequiresApproval: true, Version: "1",
			Execute: func(context.Context, json.RawMessage) (string, error) { count.Add(1); return name, nil },
		})
	}
	cfg.Model = modelFunc(func(_ context.Context, b json.RawMessage, start func() error) (ports.ModelResponse, error) {
		if err := start(); err != nil {
			return ports.ModelResponse{}, err
		}
		var req ports.ModelRequest
		if err := json.Unmarshal(b, &req); err != nil {
			return ports.ModelResponse{}, err
		}
		if req.Messages[len(req.Messages)-1].Role == "user" {
			return ports.ModelResponse{FinishReason: "tool_calls", ToolCalls: calls}, nil
		}
		return ports.ModelResponse{FinishReason: "stop", Content: "done"}, nil
	})
	return cfg, count
}

func pause(t *testing.T, rt api.Runtime) *ports.Approval {
	t.Helper()
	h := create(t, rt)
	receipt, err := h.Inject(t.Context(), "question", ports.InboxEntry{Text: "review"})
	if err != nil || receipt.Status != ports.Paused {
		t.Fatalf("pause = %+v, %v", receipt, err)
	}
	a := replay(t, rt).Pending
	if a == nil {
		t.Fatal("no pending approval")
	}
	return a
}

func control(a *ports.Approval, id, call string, kind ports.ControlKind) ports.ControlCommand {
	return ports.ControlCommand{TenantID: session.TenantID, SessionID: session.SessionID, ID: ports.CommandID(id), Reference: a.Reference, CallID: call, Kind: kind}
}

func submit(t *testing.T, rt api.Runtime, c ports.ControlCommand) ports.CommandReceipt {
	t.Helper()
	got, err := rt.SubmitControl(t.Context(), c)
	if err != nil || got.Ack != "executed" {
		t.Fatalf("control %s = %+v %v", c.ID, got, err)
	}
	return got
}

func approvalBatches(t *testing.T, log ports.SessionLog) []ports.CommittedBatch {
	t.Helper()
	r, err := log.OpenRead(t.Context(), session.TenantID, session.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	batches, err := r.ReadBatches(t.Context(), 0, 256)
	if err != nil {
		t.Fatal(err)
	}
	return batches
}

func payload(t *testing.T, e ports.EventEnvelope) event.Data {
	t.Helper()
	var d event.Data
	if err := json.Unmarshal(e.Payload, &d); err != nil {
		t.Fatal(err)
	}
	return d
}

// 一项拒绝、一项撤权，其余并行工具按逆序结束，模型结果仍按声明排序。
func TestMixedApprovalParallelCommit(t *testing.T) {
	cfg, count := approvalConfig(t, "slow", "fast", "deny", "revoked")
	var revoked, reviewer atomic.Bool
	cfg.Policy = func(_ context.Context, _ ports.TenantID, _ ports.SessionID, c ports.ToolCall) error {
		if c.ID == "revoked" && revoked.Load() {
			return ports.ErrDenied
		}
		return nil
	}
	cfg.ControlSubject = func(context.Context, ports.ControlCommand) (string, error) {
		if reviewer.Load() {
			return "reviewer", nil
		}
		return cfg.Subject, nil
	}
	release := make(chan struct{})
	for i := range 2 {
		cfg.Tools[i].ParallelSafe = true
		cfg.Tools[i].Timeout = 5 * time.Second
	}
	cfg.Tools[0].IndependentReview = true
	cfg.Tools[0].Execute = func(ctx context.Context, _ json.RawMessage) (string, error) {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-release:
			count.Add(1)
			return "first", nil
		}
	}
	cfg.Tools[1].Execute = func(context.Context, json.RawMessage) (string, error) {
		count.Add(1)
		close(release)
		return "second", nil
	}
	rt := runtimeFor(t, cfg)
	a := pause(t, rt)
	if len(a.Items) != 4 {
		t.Fatal(a.Items)
	}
	c := control(a, "one", "slow", ports.Approve)
	if _, err := rt.SubmitControl(t.Context(), c); !errors.Is(err, ports.ErrDenied) {
		t.Fatal("self approval", err)
	}
	reviewer.Store(true)
	c.ArgumentsHash = "invalid"
	if _, err := rt.SubmitControl(t.Context(), c); !errors.Is(err, ports.ErrInvalidCommand) {
		t.Fatal("hash", err)
	}
	c.ArgumentsHash = a.Items[0].ArgumentsHash
	first := submit(t, rt, c)
	if submit(t, rt, c) != first {
		t.Fatal("duplicate changed receipt")
	}
	submit(t, rt, control(a, "two", "deny", ports.Reject))
	if count.Load() != 0 || replay(t, rt).Pending.Resolved() {
		t.Fatal("partial approval dispatched")
	}
	if err := rt.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	rt = runtimeFor(t, cfg)
	if _, err := rt.Resume(t.Context(), session.TenantID, session.SessionID); !errors.Is(err, ports.ErrApprovalRequired) {
		t.Fatal(err)
	}
	revoked.Store(true)
	submit(t, rt, control(a, "rest", "", ports.Approve))
	view := replay(t, rt)
	if count.Load() != 2 || view.Status != ports.Completed || len(view.Messages) != 7 {
		t.Fatalf("unexpected run %+v", view)
	}
	for i, want := range []string{"first", "second", "approval_rejected", "denied"} {
		if got := view.Messages[i+2]; got.Content != want || got.ToolCallID != a.Calls[i].ID {
			t.Fatalf("result %d %+v", i, got)
		}
	}
	verifyDispatches(t, cfg.Log, []string{"fast", "slow"})
}

func verifyDispatches(t *testing.T, log ports.SessionLog, want []string) {
	t.Helper()
	var ids []string
	var epoch ports.LeaseEpoch
	for _, b := range approvalBatches(t, log) {
		for _, e := range b.Events {
			switch e.Type {
			case "approval/resolved":
				epoch = e.LeaseEpoch
			case "turn/resumed":
				if epoch == 0 || e.LeaseEpoch <= epoch {
					t.Fatal("resumed without a new lease")
				}
			case "tool/dispatch-recorded":
				ids = append(ids, payload(t, e).Call.ID)
			}
		}
	}
	slices.Sort(ids)
	if !slices.Equal(ids, want) {
		t.Fatalf("dispatches %v, want %v", ids, want)
	}
}

// 模拟最终决议与新写者接管之间中断。重复控制命令不会直接派发。
type interruptedApproval struct {
	ports.SessionLog
	opens atomic.Int32
}

func (l *interruptedApproval) AcquireWrite(ctx context.Context, tenant ports.TenantID, id ports.SessionID, owner string, ttl time.Duration) (ports.WriteHandle, error) {
	if l.opens.Add(1) == 2 {
		return nil, ports.ErrInterrupted
	}
	return l.SessionLog.AcquireWrite(ctx, tenant, id, owner, ttl)
}

func TestResolvedGroupSurvivesLeaseHandoff(t *testing.T) {
	cfg, count := approvalConfig(t, "a", "b")
	cfg.Log = &interruptedApproval{SessionLog: cfg.Log}
	rt := runtimeFor(t, cfg)
	a := pause(t, rt)
	command := control(a, "approve", "", ports.Approve)
	first, err := rt.SubmitControl(t.Context(), command)
	if !errors.Is(err, ports.ErrInterrupted) || first.Ack != "executed" || count.Load() != 0 {
		t.Fatal(first, err, count.Load())
	}
	if !replay(t, rt).Pending.Resolved() || submit(t, rt, command) != first {
		t.Fatal("lost approval")
	}
	if err := rt.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	rt = runtimeFor(t, cfg)
	for range 2 {
		h, err := rt.Resume(t.Context(), session.TenantID, session.SessionID)
		if err != nil {
			t.Fatal(err)
		}
		if err = h.Dispose(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	v := replay(t, rt)
	if count.Load() != 2 || v.Status != ports.Completed || !reflect.DeepEqual(v, replay(t, rt)) {
		t.Fatal(v, count.Load())
	}
	verifyDispatches(t, cfg.Log, []string{"a", "b"})
}

func TestPausedInboxAndCancellation(t *testing.T) {
	for _, mode := range []string{"resume", "cancel", "keep"} {
		t.Run(mode, func(t *testing.T) {
			cfg, count := approvalConfig(t, "read", "write")
			model := cfg.Model
			var steps atomic.Int32
			cfg.Model = modelFunc(func(ctx context.Context, b json.RawMessage, start func() error) (ports.ModelResponse, error) {
				if steps.Add(1) == 1 {
					return model.Send(ctx, b, start)
				}
				return ports.ModelResponse{FinishReason: "stop", Content: "done"}, start()
			})
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			if _, err := h.Inject(t.Context(), "run", ports.InboxEntry{Text: "review"}); err != nil {
				t.Fatal(err)
			}
			a := replay(t, rt).Pending
			submit(t, rt, control(a, "partial", "read", ports.Approve))
			for _, entry := range []ports.InboxEntry{{Mode: ports.Steering, Text: "steer"}, {Mode: ports.FollowUp, Text: "follow"}} {
				got, err := h.Inject(t.Context(), ports.CommandID(entry.Text), entry)
				if err != nil || got.Ack != "accepted" {
					t.Fatal(got, err)
				}
			}
			if v := replay(t, rt); len(v.Inbox) != 2 || v.Status != ports.Paused || count.Load() != 0 {
				t.Fatal(v)
			}
			if mode == "resume" {
				submit(t, rt, control(a, "finish", "write", ports.Approve))
			} else {
				opts := ports.CancelOptions{Target: "run", KeepInbox: mode == "keep"}
				got, err := h.Cancel(t.Context(), "stop", opts)
				if err != nil || got.Output != "cancel_requested" {
					t.Fatal(got, err)
				}
				if again, err := h.Cancel(t.Context(), "stop", opts); err != nil || again != got {
					t.Fatal(again, err)
				}
				if submit(t, rt, control(a, "late", "write", ports.Approve)).Output != "no_effect" {
					t.Fatal("late permit")
				}
			}
			v := replay(t, rt)
			if v.Pending != nil {
				t.Fatal("approval left open")
			}
			switch mode {
			case "resume":
				if v.Status != ports.Completed || count.Load() != 2 || len(v.Inbox) != 0 || v.Receipts["steer"].Ack != "executed" || v.Receipts["follow"].Status != ports.Completed {
					t.Fatal(v)
				}
			case "cancel":
				if v.Status != ports.Canceled || count.Load() != 0 || len(v.Inbox) != 0 || v.Receipts["steer"].Status != ports.Canceled || v.Receipts["follow"].Status != ports.Canceled {
					t.Fatal(v)
				}
			case "keep":
				if v.Status != ports.Canceled || count.Load() != 0 || len(v.Inbox) != 2 {
					t.Fatal(v)
				}
			}
		})
	}
}
