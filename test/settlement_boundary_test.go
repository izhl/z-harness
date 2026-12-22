package core_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

// 只有完整终帧及其唯一计量可以替代预留。流中断和局部策略拒绝的重试语义不同。
func TestStreamSettlement(t *testing.T) {
	const terminal = "data: " + `{"choices":[{"delta":{"content":"hidden"},"finish_reason":"stop"}]}` + "\n\n"
	const usage = "data: " + `{"choices":[],"usage":{"prompt_tokens":12,"completion_tokens":2,"total_tokens":14}}` + "\n\n"
	const done = "data: [DONE]\n\n"
	const full = terminal + usage + done
	for _, tc := range []struct {
		name, body  string
		valid, deny bool
		limit       int
	}{
		{"stop", full, true, false, len(full)},
		{"length", strings.Replace(full, "stop", "length", 1), true, false, 0},
		{"denied", full, true, true, 0},
		{"overrun", strings.Replace(strings.Replace(full, "12", "600", 1), "14", "602", 1), true, true, 0},
		{"unclosed", terminal + usage, false, false, 0},
		{"early", usage + terminal + done, false, false, 0},
		{"duplicate", terminal + usage + usage + done, false, false, 0},
		{"partial", strings.Replace(full, `"completion_tokens":2,`, "", 1), false, false, 0},
		{"negative", strings.Replace(full, "12", "-1", 1), false, false, 0},
		{"inconsistent", strings.Replace(full, "14", "17", 1), false, false, 0},
		{"other_response", strings.Replace(terminal, "{", `{"id":"one",`, 1) + strings.Replace(usage, "{", `{"id":"two",`, 1) + done, false, false, 0},
		{"one_byte_over", full, false, false, len(full) - 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var posts atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				posts.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				w.(http.Flusher).Flush()
				fmt.Fprint(w, tc.body)
			}))
			defer srv.Close()
			cfg := options(t)
			cfg.Offline = false
			cfg.HTTP = &ports.HTTPOptions{Endpoint: srv.URL + "/chat", Model: "local", Stream: true, MaxResponseBytes: int64(tc.limit)}
			cfg.MaxAttempts, cfg.MaxTokens, cfg.TokenBudget = 1, 8, 500
			cfg.Window = ports.Window{MaxBytes: 4096, ByteUpperBound: true}
			if tc.deny {
				cfg.FilterFrame = func(context.Context, string) (string, error) { return "", ports.ErrDenied }
			}
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			a, err := h.Inject(t.Context(), "one", ports.InboxEntry{Text: "ask"})
			v := replay(t, rt)
			ev := budgetEvents(t, h, v.LastSeq)
			expected := ev["budget/reserved"][0].Tokens
			if tc.valid {
				expected = 14
			}
			if tc.name == "overrun" {
				expected = 602
			}
			if v.ChargedTokens != expected || (v.EstimatedAttempts == 0) != tc.valid || len(ev["budget/settled"]) != 1 || posts.Load() != 1 {
				t.Fatal(v, err, expected)
			}
			if (tc.name == "length" || tc.deny) && (err == nil || a.Output != "" || len(ev["assistant/frame-committed"]) != 0) {
				t.Fatal(a, err)
			}
			if tc.name == "overrun" && v.Status != ports.NeedsVerification {
				t.Fatal(a, err)
			}
			if tc.name == "one_byte_over" && (!errors.Is(err, ports.ErrModelTooLarge) || ev["request/failed"][0].Reason != "response_too_large") {
				t.Fatal(a, err)
			}
			if tc.name == "stop" && (err != nil || a.Output != "hidden") {
				t.Fatal(a, err)
			}
		})
	}
}

// 在子会话收到完整响应后撤权或取消。只阻止交付，不丢失已发生的费用。
func TestForkSettlementAfterResponse(t *testing.T) {
	for _, mode := range []string{"revoke", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			cfg := withFork(t)
			var posts atomic.Int32
			var revoked atomic.Bool
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				posts.Add(1)
				fmt.Fprint(w, `{"choices":[{"message":{"role":"assistant","content":"answer"},"finish_reason":"stop"}],"usage":{"prompt_tokens":12,"completion_tokens":2}}`)
			}))
			defer srv.Close()
			cfg.Offline = false
			cfg.HTTP = &ports.HTTPOptions{Endpoint: srv.URL + "/chat", Model: "local"}
			cfg.AuthorizeForkSource = func(context.Context, ports.TenantID, ports.ForkOrigin) error {
				if revoked.Load() {
					return ports.ErrDenied
				}
				return nil
			}
			var cancel func() error
			cfg.FilterOutput = func(_ context.Context, s string) (string, error) {
				if posts.Load() == 2 {
					if mode == "revoke" {
						revoked.Store(true)
					} else if err := cancel(); err != nil {
						t.Error(err)
					}
				}
				return s, nil
			}
			rt := runtimeFor(t, cfg)
			input(t, create(t, rt), "parent")
			id := submit(t, rt, forkCommand("fork", replay(t, rt).LastSeq)).ChildSessionID
			h, err := rt.Resume(ctx, session.TenantID, id)
			if err != nil {
				t.Fatal(err)
			}
			cancel = func() error {
				_, err := h.Cancel(ctx, "stop", ports.CancelOptions{Target: "ask"})
				return err
			}
			a, err := h.Inject(ctx, "ask", ports.InboxEntry{Text: "ask"})
			if err == nil || a.Output != "" {
				t.Fatal(a, err)
			}
			if mode == "revoke" {
				if _, err = rt.Replay(ctx, session.TenantID, id); !errors.Is(err, ports.ErrDenied) {
					t.Fatal(err)
				}
				revoked.Store(false)
			}
			if err = rt.Close(ctx); err != nil {
				t.Fatal(err)
			}
			rt = runtimeFor(t, cfg)
			if _, err = rt.Resume(ctx, session.TenantID, id); err != nil {
				t.Fatal(err)
			}
			v, err := rt.Replay(ctx, session.TenantID, id)
			if err != nil || v.ChargedTokens != 14 || v.EstimatedAttempts != 0 || posts.Load() != 2 || v.Receipts["ask"].Output != "" || replay(t, rt).ChargedTokens != 14 {
				t.Fatal(v, err)
			}
		})
	}
}
