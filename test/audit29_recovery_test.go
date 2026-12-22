package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/izhl/z-harness/api/ports"
)

type audit29RetryCancel struct {
	*contextModel
	entered  chan struct{}
	prepares int
}

func (m *audit29RetryCancel) Prepare(ctx context.Context, r ports.ModelRequest) (json.RawMessage, error) {
	m.prepares++
	if m.prepares == 2 {
		close(m.entered)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return m.contextModel.Prepare(ctx, r)
}

// 在旧派发因 transport 已失败、下一路由的 Prepare 已开始后显式取消。
func TestAudit29CancelRetry(t *testing.T) {
	cfg, _ := approvalConfig(t)
	m := &audit29RetryCancel{contextModel: retryFixture().contextModel, entered: make(chan struct{})}
	cfg.Model, cfg.MaxTokens, cfg.RetryDelay = m, 8, time.Millisecond
	cfg.Window = ports.Window{MaxBytes: 4096, ByteUpperBound: true}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	ctx := t.Context()
	done := make(chan error, 1)
	go func() { _, err := h.Inject(ctx, "first", ports.InboxEntry{Text: "ask"}); done <- err }()
	select {
	case <-m.entered:
	case err := <-done:
		t.Fatal(err)
	case <-time.After(5 * time.Second):
		t.Fatal("no retry")
	}
	cancel, err := h.Cancel(ctx, "cancel", ports.CancelOptions{Target: "first", KeepInbox: true})
	if err != nil {
		t.Fatal(err)
	}
	err = <-done
	v := replay(t, rt)
	log := budgetEvents(t, h, v.LastSeq)
	t.Logf("cancel=%+v injectErr=%v turn=%s receipt=%+v charged=%d sends=%d dispatched=%d settled=%d failed=%d ended=%d", cancel, err, v.Status, v.Receipts["first"], v.ChargedTokens, len(m.requests), len(log["request/dispatched"]), len(log["budget/settled"]), len(log["request/failed"]), len(log["request/attempt-ended"]))
	if err := h.Dispose(ctx); err != nil {
		t.Fatal(err)
	}
	h, err2 := rt.Resume(ctx, session.TenantID, session.SessionID)
	if err2 != nil {
		t.Fatal(err2)
	}
	after := replay(t, rt)
	afterLog := budgetEvents(t, h, after.LastSeq)
	t.Logf("resumed status=%s charged=%d sends=%d ended=%s", after.Status, after.ChargedTokens, len(m.requests), afterLog["request/attempt-ended"][0].Reason)
	if !errors.Is(err, context.Canceled) || errors.Is(err, ports.ErrCorrupt) || v.Status != ports.Canceled || v.Receipts["first"].Ack != "executed" || len(log["budget/settled"]) != 1 {
		t.Error("cancellation did not close the original request and settle its dispatch")
	}
}
