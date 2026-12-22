package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

var session = ports.CreateOptions{TenantID: "demo", SessionID: "test"}

func options(t *testing.T) api.Options {
	t.Helper()
	dir := t.TempDir()
	return api.Options{Subject: "owner", TenantID: session.TenantID, Offline: true, DataDir: filepath.Join(dir, "data"), KeyDir: filepath.Join(dir, "keys")}
}

func runtimeFor(t *testing.T, cfg api.Options) api.Runtime {
	t.Helper()
	rt, err := core.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := rt.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return rt
}

func create(t *testing.T, rt api.Runtime) api.AgentHandle {
	t.Helper()
	h, err := rt.Create(t.Context(), session)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func replay(t *testing.T, rt api.Runtime) ports.ReplayView {
	t.Helper()
	view, err := rt.Replay(t.Context(), session.TenantID, session.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	return view
}

func TestIndependentSessionsAndIdentity(t *testing.T) {
	ctx := t.Context()
	cfg := options(t)
	rt := runtimeFor(t, cfg)
	if h, err := rt.Resume(ctx, "other", "test"); h != nil || !errors.Is(err, ports.ErrTenantMismatch) {
		t.Fatal(h, err)
	}
	h := create(t, rt)
	if _, err := h.Subscribe(ctx, 100); !errors.Is(err, ports.ErrInvalidCursor) {
		t.Fatal(err)
	}
	sub, err := h.Subscribe(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	input := ports.InboxEntry{Text: "<a> & 1"}
	first, err := h.Inject(ctx, "q", input)
	if err != nil || first.Output != input.Text || first.Status != ports.Completed {
		t.Fatalf("%+v %v", first, err)
	}
	again, err := h.Inject(ctx, "q", input)
	if err != nil || again != first {
		t.Fatal(again, err)
	}
	if _, err := h.Inject(ctx, "q", ports.InboxEntry{Text: "other"}); !errors.Is(err, ports.ErrCommandConflict) {
		t.Fatal(err)
	}
	wait, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for seq := ports.EventSeq(2); seq <= first.Seq; seq++ {
		msg, err := sub.Next(wait)
		if err != nil || msg.Seq != seq {
			t.Fatal(msg, err)
		}
	}
	if err := h.Dispose(ctx); err != nil {
		t.Fatal(err)
	}
	if err := h.Dispose(ctx); err != nil {
		t.Fatal(err)
	}
	view := replay(t, rt)
	if view.ChargedTokens <= 0 || !reflect.DeepEqual(view, replay(t, rt)) {
		t.Fatal("unstable replay")
	}
	if err := rt.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.Replay(ctx, "demo", "test"); !errors.Is(err, ports.ErrClosed) {
		t.Fatal(err)
	}
	cfg.Subject = "other"
	outsider := runtimeFor(t, cfg)
	if _, err := outsider.Replay(ctx, "demo", "test"); !errors.Is(err, ports.ErrDenied) {
		t.Fatal(err)
	}
	cfg.Subject = "owner"
	cfg.Offline = false
	reader := runtimeFor(t, cfg)
	if h, err := reader.Resume(ctx, "demo", "test"); !errors.Is(err, ports.ErrSessionReadOnly) || h != nil {
		t.Fatal(h, err)
	}
	if !reflect.DeepEqual(view, replay(t, reader)) {
		t.Fatal("reader mutated log")
	}
}

type modelFunc func(context.Context, json.RawMessage, func() error) (ports.ModelResponse, error)

func (f modelFunc) Prepare(_ context.Context, r ports.ModelRequest) (json.RawMessage, error) {
	return json.Marshal(r)
}
func (f modelFunc) Send(ctx context.Context, b json.RawMessage, start func() error) (ports.ModelResponse, error) {
	return f(ctx, b, start)
}

func TestStopWaitingDoesNotRevokeAcceptance(t *testing.T) {
	cfg := options(t)
	cfg.Offline = false
	started := make(chan struct{})
	release := make(chan struct{})
	cfg.Model = modelFunc(func(ctx context.Context, _ json.RawMessage, start func() error) (ports.ModelResponse, error) {
		if err := start(); err != nil {
			return ports.ModelResponse{}, err
		}
		close(started)
		select {
		case <-ctx.Done():
			return ports.ModelResponse{}, ctx.Err()
		case <-release:
		}
		return ports.ModelResponse{FinishReason: "stop", Content: "done"}, nil
	})
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		select {
		case <-started:
			cancel()
		case <-ctx.Done():
		}
	}()
	got, err := h.Inject(ctx, "q", ports.InboxEntry{Text: "test"})
	if !errors.Is(err, context.Canceled) || got.Ack != "accepted" {
		t.Fatalf("%+v %v", got, err)
	}
	if _, err = h.Inject(t.Context(), "other", ports.InboxEntry{Text: "test"}); !errors.Is(err, ports.ErrBusy) {
		t.Fatal(err)
	}
	close(release)
	wait, cancelWait := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelWait()
	sub, err := h.Subscribe(wait, got.Seq)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	for {
		e, err := sub.Next(wait)
		if err != nil {
			t.Fatal(err)
		}
		if e.Type == "command/executed" {
			break
		}
	}
	if replay(t, rt).Receipts["q"].Output != "done" {
		t.Fatal("accepted command was lost")
	}
}

func TestApprovalGroup(t *testing.T) {
	for _, kind := range []string{"approve", "reject", "revoke", "expire"} {
		t.Run(kind, func(t *testing.T) {
			cfg := options(t)
			cfg.Offline = false
			var model, executed atomic.Int32
			var allow atomic.Bool
			allow.Store(true)
			cfg.Model = modelFunc(func(_ context.Context, _ json.RawMessage, start func() error) (ports.ModelResponse, error) {
				if err := start(); err != nil {
					return ports.ModelResponse{}, err
				}
				if model.Add(1) == 1 {
					calls := []ports.ToolCall{{ID: "a", Name: "read", Arguments: json.RawMessage("{}")}, {ID: "b", Name: "write", Arguments: json.RawMessage("{}")}}
					return ports.ModelResponse{FinishReason: "tool_calls", ToolCalls: calls}, nil
				}
				return ports.ModelResponse{FinishReason: "stop", Content: "ok"}, nil
			})
			for _, name := range []string{"read", "write"} {
				spec := ports.ToolSpec{Definition: ports.ToolDefinition{Name: name, Schema: json.RawMessage(`{"type":"object"}`)}, Version: "1",
					Execute: func(context.Context, json.RawMessage) (string, error) { executed.Add(1); return name, nil }}
				if name == "read" {
					spec.Class = ports.ReadOnly
				}
				cfg.Tools = append(cfg.Tools, spec)
			}
			cfg.Policy = func(context.Context, ports.TenantID, ports.SessionID, ports.ToolCall) error {
				if !allow.Load() {
					return ports.ErrDenied
				}
				return nil
			}
			cfg.AuthorizeControl = func(context.Context, ports.ControlCommand) error { return nil }
			if kind == "expire" {
				cfg.ApprovalTTL = 100 * time.Millisecond
			}
			ctx := t.Context()
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			receipt, err := h.Inject(ctx, "run", ports.InboxEntry{Text: "go"})
			if err != nil || receipt.Status != ports.Paused || executed.Load() != 0 {
				t.Fatal(receipt, err)
			}
			pending := replay(t, rt).Pending
			if kind == "expire" {
				deadline := time.Now().Add(3 * time.Second)
				for replay(t, rt).Pending != nil && time.Now().Before(deadline) {
					time.Sleep(10 * time.Millisecond)
				}
				if replay(t, rt).Status != ports.Failed || executed.Load() != 0 || model.Load() != 1 {
					t.Fatal("expiry failed")
				}
				return
			}
			if pending == nil || len(pending.Calls) != 2 {
				t.Fatal(pending)
			}
			cmd := ports.ControlCommand{TenantID: "demo", SessionID: "test", ID: "resolve", Reference: pending.Reference, Kind: ports.Approve}
			if kind == "reject" {
				cmd.Kind = ports.Reject
			}
			if kind == "revoke" {
				allow.Store(false)
			}
			if h, err := rt.Resume(ctx, "demo", "test"); h != nil || !errors.Is(err, ports.ErrApprovalRequired) {
				t.Fatal(h, err)
			}
			updated := cfg
			updated.Tools = append([]ports.ToolSpec(nil), cfg.Tools...)
			updated.Tools[0].Version = "2"
			if _, err := runtimeFor(t, updated).SubmitControl(ctx, cmd); !errors.Is(err, ports.ErrBinding) {
				t.Fatal(err)
			}
			updated = cfg
			updated.AuthorizeControl = nil
			if _, err := runtimeFor(t, updated).SubmitControl(ctx, cmd); !errors.Is(err, ports.ErrDenied) {
				t.Fatal(err)
			}
			got, err := rt.SubmitControl(ctx, cmd)
			if err != nil {
				t.Fatal(err)
			}
			again, err := rt.SubmitControl(ctx, cmd)
			if err != nil || got != again {
				t.Fatal(got, again, err)
			}
			view := replay(t, rt)
			if view.Status != ports.Completed || view.Pending != nil || view.Receipts["run"].Output != "ok" || len(view.Messages) != 5 || view.Messages[2].ToolCallID != "a" || view.Messages[3].ToolCallID != "b" {
				t.Fatalf("%+v", view)
			}
			var want int32
			if kind == "approve" {
				want = 2
			}
			if executed.Load() != want || model.Load() != 2 {
				t.Fatal(executed.Load(), model.Load())
			}
		})
	}
}
