package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

func receiptBranch(t *testing.T, cfg api.Options, revoked *atomic.Bool) (api.Runtime, api.AgentHandle, ports.SessionID) {
	t.Helper()
	cfg.AuthorizeForkSource = func(context.Context, ports.TenantID, ports.ForkOrigin) error {
		if revoked.Load() {
			return ports.ErrDenied
		}
		return nil
	}
	var first atomic.Bool
	model := cfg.Model
	cfg.Model = modelFunc(func(ctx context.Context, b json.RawMessage, start func() error) (ports.ModelResponse, error) {
		if !first.Swap(true) {
			return contextDone(), start()
		}
		return model.Send(ctx, b, start)
	})
	rt := runtimeFor(t, cfg)
	input(t, create(t, rt), "seed")
	id := submit(t, rt, forkCommand("branch", replay(t, rt).LastSeq)).ChildSessionID
	h, err := rt.Resume(t.Context(), session.TenantID, id)
	if err != nil {
		t.Fatal(err)
	}
	return rt, h, id
}

// 回执是独立的交付边界。撤权不应抹掉已完成的操作，恢复授权后也不能重做操作。
func TestReceiptGuard(t *testing.T) {
	t.Run("cancel", func(t *testing.T) {
		cfg := withFork(t)
		started := make(chan struct{})
		cfg.Offline = false
		cfg.Model = modelFunc(func(ctx context.Context, _ json.RawMessage, start func() error) (ports.ModelResponse, error) {
			if err := start(); err != nil {
				return ports.ModelResponse{}, err
			}
			close(started)
			<-ctx.Done()
			return ports.ModelResponse{}, ctx.Err()
		})
		var revoked atomic.Bool
		_, h, _ := receiptBranch(t, cfg, &revoked)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, err := h.Inject(ctx, "ask", ports.InboxEntry{Text: "wait"})
			done <- err
		}()
		select {
		case <-started:
		case err := <-done:
			t.Fatal("请求未进入在途状态", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		opts := ports.CancelOptions{Target: "ask"}
		first, err := h.Cancel(ctx, "stop", opts)
		if err != nil || first.Output != "cancel_requested" {
			t.Fatal(first, err)
		}
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		revoked.Store(true)
		if got, err := h.Cancel(ctx, "stop", opts); !errors.Is(err, ports.ErrDenied) || got != (ports.CommandReceipt{}) {
			t.Error("撤权后交付了旧取消回执", got, err)
		}
		revoked.Store(false)
		if got, err := h.Cancel(ctx, "stop", opts); err != nil || got != first {
			t.Fatal(got, err)
		}
	})

	t.Run("verify", func(t *testing.T) {
		cfg, writes := approvalConfig(t, "write")
		var revoked atomic.Bool
		var queries atomic.Int32
		spec := &cfg.Tools[0]
		spec.Class, spec.Idempotency = ports.NonIdempotent, ports.Queryable
		spec.Execute = nil
		spec.ExecuteWithKey = func(context.Context, string, json.RawMessage) (string, error) {
			writes.Add(1)
			return "", errors.New("reply lost")
		}
		spec.LookupOutcome = func(context.Context, string) (ports.VerificationConclusion, string, error) {
			queries.Add(1)
			revoked.Store(true)
			return ports.ConfirmedSuccess, "private-evidence", nil
		}
		rt, h, id := receiptBranch(t, cfg, &revoked)
		ctx := t.Context()
		if r, err := h.Inject(ctx, "ask", ports.InboxEntry{Text: "write"}); err != nil || r.Status != ports.Paused {
			t.Fatal(r, err)
		}
		v, err := rt.Replay(ctx, session.TenantID, id)
		if err != nil || v.Pending == nil {
			t.Fatal(v.Status, err)
		}
		approve := control(v.Pending, "allow", "write", ports.Approve)
		approve.SessionID = id
		if _, err := rt.SubmitControl(ctx, approve); !errors.Is(err, ports.ErrUnverified) {
			t.Fatal(err)
		}
		v, err = rt.Replay(ctx, session.TenantID, id)
		if err != nil || len(v.Unverified) != 1 {
			t.Fatal(v.Unverified, err)
		}
		c := ports.ControlCommand{TenantID: session.TenantID, SessionID: id, ID: "verify", Kind: ports.VerifyOutcome,
			CallID: "write", Reference: v.Unverified[0], Conclusion: ports.QueryOutcome}
		if got, err := rt.SubmitControl(ctx, c); !errors.Is(err, ports.ErrDenied) || got != (ports.CommandReceipt{}) {
			t.Error("核验期间撤权后仍交付了证据", got, err)
		}
		revoked.Store(false)
		if got := submit(t, rt, c); got.Evidence != "private-evidence" || got.Conclusion != ports.ConfirmedSuccess || queries.Load() != 1 || writes.Load() != 1 {
			t.Fatal(got, queries.Load(), writes.Load())
		}
	})
}
