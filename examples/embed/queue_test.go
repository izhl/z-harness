package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

// 只从公开入口观察 A 的同步结果、B 的异步失败和 C 的待领取状态。
func TestExternalQueue(t *testing.T) {
	ctx := testContext(t)
	started, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	server := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return
			}
		}
		fmt.Fprint(w, `{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":12,"completion_tokens":2}}`)
	})
	cfg := options(t.TempDir(), server)
	cfg.Tools = nil
	cfg.Window = ports.Window{MaxBytes: 4096, ByteUpperBound: true}
	cfg.TokenBudget, cfg.MaxTokens = 600, 8
	rt := openRuntime(t, cfg)
	h := create(t, ctx, rt)
	done := make(chan error, 1)
	go func() {
		r, e := h.Inject(ctx, "a", ports.InboxEntry{Text: "a"})
		if e == nil && (r.Status != ports.Completed || r.Output != "ok") {
			e = fmt.Errorf("A %v", r)
		}
		done <- e
	}()
	select {
	case <-started:
	case e := <-done:
		t.Fatalf("A %v", e)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for _, id := range []ports.CommandID{"b", "c"} {
		s := "later"
		if id == "b" {
			s = strings.Repeat("x", 1000)
		}
		r, e := h.Inject(ctx, id, ports.InboxEntry{Text: s, Mode: ports.FollowUp})
		if e != nil || r.Ack != "accepted" {
			t.Fatal(r, e)
		}
	}
	close(release)
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	// A 的结果不再等待后续命令。以 B 的持久回执作为重启边界。
	sub, err := h.Subscribe(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	for {
		e, err := sub.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var d struct {
			Command ports.CommandID `json:"command"`
		}
		if e.Type == "command/executed" && json.Unmarshal(e.Payload, &d) == nil && d.Command == "b" {
			break
		}
	}
	for i := range 2 {
		if i > 0 {
			if e := rt.Close(ctx); e != nil {
				t.Fatal(e)
			}
			rt = openRuntime(t, cfg)
			if _, e := rt.Resume(ctx, session.TenantID, session.SessionID); e != nil {
				t.Fatal(e)
			}
		}
		v, e := rt.Replay(ctx, session.TenantID, session.SessionID)
		if e != nil || calls.Load() != 1 || v.ChargedTokens != 14 || v.Receipts["a"].Status != ports.Completed || v.Receipts["b"].Status != ports.Failed || v.Receipts["c"].Ack != "accepted" || len(v.Inbox) != 1 || v.Inbox[0].ID != "c" {
			t.Fatal(v, e)
		}
	}
	t.Log("外部消费方排队 A 完成 B 拒绝 C 待领取，请求 1 次，结算 14 tokens，恢复后无追加")
}
