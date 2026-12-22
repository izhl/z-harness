package main

import (
	"context"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

// 让 B 在服务端阻塞，A 的首次调用和重投都必须取得同一持久回执。
func TestExternalReceipt(t *testing.T) {
	ctx := testContext(t)
	first, second, queued, release := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	endpoint := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(first)
			select {
			case <-queued:
			case <-ctx.Done():
				return
			}
		} else {
			close(second)
			select {
			case <-release:
			case <-ctx.Done():
				return
			}
		}
		fmt.Fprint(w, `{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"ok"}}]}`)
	})
	cfg := options(t.TempDir(), endpoint)
	cfg.Tools = nil
	rt := openRuntime(t, cfg)
	h := create(t, ctx, rt)
	defer close(release)
	result := make(chan ports.CommandReceipt, 1)
	input := ports.InboxEntry{Text: "one"}
	go func() {
		a, err := h.Inject(ctx, "a", input)
		if err != nil {
			t.Error(err)
		}
		result <- a
	}()
	select {
	case <-first:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	b, err := h.Inject(ctx, "b", ports.InboxEntry{Text: "two", Mode: ports.FollowUp})
	close(queued)
	if err != nil || b.Ack != "accepted" {
		t.Fatal(b, err)
	}
	select {
	case <-second:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case a := <-result:
		again, err := h.Inject(ctx, "a", input)
		v, e := rt.Replay(ctx, session.TenantID, session.SessionID)
		if err != nil || e != nil || again != a || v.Receipts["a"] != a || a.Status != ports.Completed || calls.Load() != 2 {
			t.Fatal(a, again, err, e)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestExternalSettlement(t *testing.T) {
	for _, tc := range []struct {
		name, finish string
		prompt       int
		status       ports.Status
	}{
		{"length", "length", 12, ports.Failed}, {"denied", "stop", 12, ports.Failed}, {"overrun", "length", 600, ports.NeedsVerification},
		{"invalid_call", "tool_calls", 12, ports.Failed}, {"invalid_overrun", "tool_calls", 600, ports.NeedsVerification},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := testContext(t)
			var count atomic.Int32
			endpoint := testServer(t, func(w http.ResponseWriter, r *http.Request) {
				count.Add(1)
				if tc.finish == "tool_calls" {
					fmt.Fprintf(w, `{"choices":[{"finish_reason":"tool_calls","message":{"role":"assistant","tool_calls":[{"id":"c","type":"function","function":{"name":"lookup","arguments":"[]"}}]}}],"usage":{"prompt_tokens":%d,"completion_tokens":2}}`, tc.prompt)
					return
				}
				fmt.Fprintf(w, `{"choices":[{"finish_reason":"%s","message":{"role":"assistant","content":"hidden"}}],"usage":{"prompt_tokens":%d,"completion_tokens":2}}`, tc.finish, tc.prompt)
			})
			cfg := options(t.TempDir(), endpoint)
			cfg.Tools = nil
			cfg.Window = ports.Window{ByteUpperBound: true, MaxBytes: 4096}
			cfg.MaxTokens, cfg.TokenBudget = 8, 500
			cfg.FilterFrame = func(context.Context, string) (string, error) { return "", ports.ErrDenied }
			rt := openRuntime(t, cfg)
			h := create(t, ctx, rt)
			a, err := h.Inject(ctx, "a", ports.InboxEntry{Text: "ok"})
			if err == nil || a.Status != tc.status || a.Output != "" {
				t.Fatal(a, err)
			}
			if err = rt.Close(ctx); err != nil {
				t.Fatal(err)
			}
			rt = openRuntime(t, cfg)
			h, err = rt.Resume(ctx, session.TenantID, session.SessionID)
			if err != nil {
				t.Fatal(err)
			}
			if tc.status == ports.NeedsVerification {
				if _, err = h.Inject(ctx, "b", ports.InboxEntry{Text: "next"}); err == nil {
					t.Fatal("missing stop")
				}
			}
			v, err := rt.Replay(ctx, session.TenantID, session.SessionID)
			if err != nil || v.ChargedTokens != int64(tc.prompt+2) || v.EstimatedAttempts != 0 || count.Load() != 1 {
				t.Fatal(v, err)
			}
		})
	}
}
