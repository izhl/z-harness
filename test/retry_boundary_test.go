package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/sessionlog/jsonl"
)

type retryBarrier struct {
	*contextModel
	phase   string
	reads   int
	entered chan struct{}
	crash   bool
}

func (m *retryBarrier) wait(ctx context.Context) {
	close(m.entered)
	<-ctx.Done()
	if m.crash {
		// Cancel 已持久化，尚未提交 B4。
		os.Exit(79)
	}
}

func (m *retryBarrier) Prepare(ctx context.Context, req ports.ModelRequest) (json.RawMessage, error) {
	if m.reads == 1 {
		switch m.phase {
		case "prepare":
			m.wait(ctx)
			return nil, ctx.Err()
		case "late_prepare":
			// 模拟回调忽略取消并返回合法报文。
			m.wait(ctx)
		case "timeout":
			return nil, context.DeadlineExceeded
		}
	}
	return m.contextModel.Prepare(ctx, req)
}

func (m *retryBarrier) CountInputTokens(ctx context.Context, _ json.RawMessage) (int, error) {
	m.reads++
	if m.phase == "meter" && m.reads == 2 || m.phase == "reserve" && m.reads == 3 {
		m.wait(ctx)
		return 21, nil // 取消已生效，不得改判为计量冲突。
	}
	return 20, nil
}

func TestRetryCancellation(t *testing.T) {
	for _, phase := range []string{"prepare", "late_prepare", "meter", "backoff", "reserve"} {
		for _, route := range []string{"primary", "fallback"} {
			t.Run(phase+"/"+route, func(t *testing.T) { runRetryCancel(t, phase, route, false) })
		}
	}
}

func TestRetryCancelCrash(t *testing.T) {
	for _, phase := range []string{"prepare", "reserve"} {
		t.Run(phase, func(t *testing.T) { runRetryCancel(t, phase, "fallback", true) })
	}
}

func runRetryCancel(t *testing.T, phase, route string, crash bool) {
	t.Helper()
	cfg, _ := approvalConfig(t)
	child := false
	if crash {
		dir := os.Getenv("Z_HARNESS_CANCEL_DIR")
		child = dir != ""
		if !child {
			dir = t.TempDir()
			cmd := exec.Command(os.Args[0], "-test.run=^"+strings.ReplaceAll(t.Name(), "/", "$/^")+"$")
			cmd.Env = append(os.Environ(), "Z_HARNESS_CANCEL_DIR="+dir)
			out, err := cmd.CombinedOutput()
			var ee *exec.ExitError
			if !errors.As(err, &ee) || ee.ExitCode() != 79 {
				t.Fatal(string(out), err)
			}
		}
		log, err := jsonl.New(filepath.Join(dir, "data"), filepath.Join(dir, "keys"))
		if err != nil {
			t.Fatal(err)
		}
		cfg.Log = log
	}
	m := &retryBarrier{contextModel: retryFixture().contextModel, phase: phase, entered: make(chan struct{}), crash: child}
	cfg.Model, cfg.MaxTokens, cfg.RetryDelay = m, 8, time.Millisecond
	cfg.Window = ports.Window{Tokens: 4096}
	if route == "fallback" {
		cfg.Failover = m
	}
	if phase == "backoff" {
		cfg.RetryDelay = time.Minute
		cfg.Observer = contextObserver(func(o ports.Observation) {
			if o.Type == "request/attempt-ended" {
				close(m.entered)
			}
		})
	}
	rt := runtimeFor(t, cfg)
	ctx := t.Context()
	settled := phase == "backoff" || phase == "reserve"
	if !crash || child {
		h := create(t, rt)
		done := make(chan error, 1)
		go func() { _, err := h.Inject(ctx, "first", ports.InboxEntry{Text: "ask"}); done <- err }()
		select {
		case <-m.entered:
		case err := <-done:
			t.Fatal("did not reach retry", err)
		case <-time.After(10 * time.Second):
			t.Fatal("retry timed out")
		}
		if _, err := h.Inject(ctx, "next", ports.InboxEntry{Mode: ports.Steering, Text: "queued"}); err != nil {
			t.Fatal(err)
		}
		if r, err := h.Cancel(ctx, "cancel", ports.CancelOptions{Target: "first", KeepInbox: true}); err != nil || r.Ack != "executed" || r.Output != "cancel_requested" {
			t.Fatal(r, err)
		}
		if err := <-done; !errors.Is(err, context.Canceled) || errors.Is(err, ports.ErrCorrupt) {
			t.Fatal(err)
		}
		v := replay(t, rt)
		if v.Status != ports.Canceled || v.Receipts["first"].Ack != "executed" || len(m.requests) != 1 || v.ChargedTokens != 28 {
			t.Fatal(v)
		}
		if err := h.Dispose(ctx); err != nil {
			t.Fatal(err)
		}
	} else {
		before := replay(t, rt)
		if before.Status != ports.Running || before.Receipts["cancel"].Ack != "executed" || (before.ChargedTokens == 28) != settled {
			t.Fatal(before)
		}
	}
	checkCanceledRetry(t, rt, settled, crash, phase, route)
	if crash && len(m.requests) != 0 || !crash && len(m.requests) != 1 {
		t.Fatal(m.requests)
	}
	if !crash {
		rejectBrokenFailure(t, cfg.Log, "request/failed", nil)
		rejectBrokenFailure(t, cfg.Log, "request/failed", func(d *event.Data) { d.Basis = "limited" })
		rejectBrokenFailure(t, cfg.Log, "command/executed", func(d *event.Data) { d.Status = ports.Completed })
	}
}

func checkCanceledRetry(t *testing.T, rt api.Runtime, settled, crash bool, phase, route string) {
	t.Helper()
	ctx := t.Context()
	var first ports.ReplayView
	for i := range 2 {
		h, err := rt.Resume(ctx, session.TenantID, session.SessionID)
		if err != nil {
			t.Fatal(err)
		}
		v := replay(t, rt)
		if v.Status != ports.Canceled || v.ChargedTokens != 28 || v.EstimatedAttempts != 1 || len(v.Inbox) != 1 || v.Inbox[0].ID != "next" || v.Receipts["next"].Ack != "accepted" {
			t.Fatal(v)
		}
		if i == 0 {
			first = v
		}
		r, err := h.Inject(ctx, "first", ports.InboxEntry{Text: "ask"})
		if err != nil || r.Ack != "executed" || r.Status != ports.Canceled || r != first.Receipts["first"] || !reflect.DeepEqual(v.Receipts, first.Receipts) {
			t.Fatal(r, err)
		}
		log := budgetEvents(t, h, v.LastSeq)
		for _, k := range []string{"request/failed", "request/attempt-ended", "budget/settled", "budget/reserved", "request/dispatched", "turn/ended", "step/ended"} {
			if len(log[k]) != 1 {
				t.Fatal(k, log[k])
			}
		}
		d, end := log["request/failed"][0], log["request/attempt-ended"][0]
		if d.Attempt != end.Attempt || d.Reason != "canceled" || end.Retry != settled || (d.RecoveryToken != "") != crash {
			t.Fatal(d, end)
		}
		if crash && !settled {
			// 崩溃前没有持久化尝试终因，恢复不得猜测 transport。
			if d.Basis != "" || end.Reason != "canceled" {
				t.Fatal(d, end)
			}
		} else if d.Basis != "transport" || end.Reason != d.Basis {
			t.Fatal(d, end)
		}
		if !crash && phase == "prepare" && (d.Route != route || !d.ValidRejection()) {
			t.Fatal(d)
		}
		if err := h.Dispose(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRetryPrepareTimeout(t *testing.T) {
	cfg, _ := approvalConfig(t)
	m := &retryBarrier{contextModel: retryFixture().contextModel, phase: "timeout"}
	cfg.Model, cfg.MaxTokens, cfg.Window = m, 8, ports.Window{Tokens: 4096}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	r, err := h.Inject(t.Context(), "first", ports.InboxEntry{Text: "ask"})
	v := replay(t, rt)
	if !errors.Is(err, context.DeadlineExceeded) || r.Status != ports.Failed || v.ChargedTokens != 28 || len(m.requests) != 1 {
		t.Fatal(r, err, v)
	}
	log := budgetEvents(t, h, v.LastSeq)
	d := log["request/failed"][0]
	if d.Reason != "budget_exceeded" || d.Basis != "transport" || !d.ValidRejection() || log["request/attempt-ended"][0].Reason != d.Basis {
		t.Fatal(d)
	}
}
