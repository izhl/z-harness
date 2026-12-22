package core_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

// The last LF is part of each event. Prefetch, CRLF and split writes must agree.
func TestStreamEventBoundary(t *testing.T) {
	const first = ": note\r\n\r\ndata: " + `{"choices":[{"delta":{"content":"first"}}]}` + "\r\n\r\n"
	const second = "data: " + `{"choices":[{"delta":{"content":"second"},"finish_reason":"stop"}],"usage":{"prompt_tokens":12,"completion_tokens":2}}` + "\n\n"
	const body = first + second + "data: [DONE]\n\n"
	for _, x := range []struct {
		name                           string
		limit, split, filtered, frames int
		reason                         string
	}{
		{"before", len(first) - 1, 0, 0, 0, "response_too_large"},
		{"after", len(first), 0, 1, 1, "response_too_large"},
		{"cross", len(first+second) - 1, 0, 1, 1, "response_too_large"},
		{"split", len(first+second) - 1, len(first+second) - 1, 1, 1, "response_too_large"},
		{"denied", len(first), 0, 1, 0, "policy_blocked"},
		{"buffer", len(first), 0, 0, 0, "output_buffer_exceeded"},
		{"exact", len(body), len(first) - 1, 2, 2, ""},
	} {
		t.Run(x.name, func(t *testing.T) {
			var posts, calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				posts.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprint(w, body[:x.split])
				w.(http.Flusher).Flush()
				fmt.Fprint(w, body[x.split:])
			}))
			defer srv.Close()
			cfg := options(t)
			cfg.Offline = false
			cfg.HTTP = &ports.HTTPOptions{Endpoint: srv.URL + "/chat", Model: "local", Stream: true, MaxResponseBytes: int64(x.limit)}
			cfg.Window = ports.Window{ByteUpperBound: true, MaxBytes: 4096}
			cfg.MaxTokens = 8
			if x.name == "buffer" {
				cfg.BufferBytes = 1
				cfg.FilterOutput = func(_ context.Context, s string) (string, error) { calls.Add(1); return s, nil }
			} else {
				cfg.FilterFrame = func(_ context.Context, s string) (string, error) {
					calls.Add(1)
					if x.name == "denied" {
						return "", ports.ErrDenied
					}
					return s, nil
				}
			}
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			a, err := h.Inject(t.Context(), "one", ports.InboxEntry{Text: "ask"})
			v := replay(t, rt)
			ev := budgetEvents(t, h, v.LastSeq)
			frames := ev["assistant/frame-committed"]
			if posts.Load() != 1 || len(ev["budget/settled"]) != 1 || int(calls.Load()) != x.filtered || len(frames) != x.frames || len(frames) > 0 && frames[0].Result != "first" {
				t.Fatal(a, err, posts.Load(), calls.Load(), len(frames))
			}
			if x.reason == "" {
				if err != nil || a.Output != "firstsecond" || v.ChargedTokens != 14 || v.EstimatedAttempts != 0 {
					t.Fatal(a, err, v)
				}
				return
			}
			anchors := x.frames
			if x.reason != "response_too_large" {
				anchors = 1 // 策略拦截也须留下空中断锚点。
			}
			if err == nil || len(ev["request/failed"]) != 1 || ev["request/failed"][0].Reason != x.reason ||
				errors.Is(err, ports.ErrModelTooLarge) != (x.reason == "response_too_large") ||
				v.EstimatedAttempts != 1 || v.ChargedTokens != ev["budget/reserved"][0].Tokens ||
				len(ev["assistant/message-interrupted"]) != anchors {
				t.Fatal(a, err, v, ev["request/failed"])
			}
		})
	}
}

func TestTerminalUsageWithoutToolDelivery(t *testing.T) {
	for _, msg := range []struct{ name, fields string }{
		{"refusal", `"refusal":"policy"`},
		{"arguments", `"tool_calls":[{"type":"function","id":"c","function":{"name":"lookup","arguments":"[]"}}]`},
	} {
		t.Run(msg.name, func(t *testing.T) {
			cfg := withFork(t)
			var posts atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if posts.Add(1) == 1 {
					fmt.Fprint(w, `{"choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":12,"completion_tokens":2}}`)
					return
				}
				finish := "stop"
				if msg.name == "arguments" {
					finish = "tool_calls"
				}
				fmt.Fprintf(w, `{"choices":[{"message":{"role":"assistant",%s},"finish_reason":"%s"}],"usage":{"prompt_tokens":600,"completion_tokens":2,"total_tokens":602}}`, msg.fields, finish)
			}))
			defer srv.Close()
			cfg.Offline = false
			cfg.HTTP = &ports.HTTPOptions{Endpoint: srv.URL + "/chat", Model: "local"}
			cfg.MaxTokens, cfg.TokenBudget = 8, 590
			cfg.Window = ports.Window{ByteUpperBound: true, MaxBytes: 4096}
			cfg.Price = ports.Price{Currency: "USD", Source: "test", InputMicros: 1, OutputMicros: 3}
			ctx := t.Context()
			rt := runtimeFor(t, cfg)
			input(t, create(t, rt), "parent")
			id := submit(t, rt, forkCommand("fork", replay(t, rt).LastSeq)).ChildSessionID
			for i := range 2 {
				if i == 1 {
					if err := rt.Close(ctx); err != nil {
						t.Fatal(err)
					}
					rt = runtimeFor(t, cfg)
				}
				child, err := rt.Resume(ctx, session.TenantID, id)
				if err != nil {
					t.Fatal(err)
				}
				if a, err := child.Inject(ctx, ports.CommandID(fmt.Sprintf("ask%d", i)), ports.InboxEntry{Text: "ask"}); err == nil || a.Output != "" {
					t.Fatal(a, err)
				}
				v, err := rt.Replay(ctx, session.TenantID, id)
				if err != nil || v.Status != ports.NeedsVerification || v.ChargedTokens != 602 || v.CostMicros != 606 || v.EstimatedAttempts != 0 || posts.Load() != 2 || replay(t, rt).ChargedTokens != 14 {
					t.Fatal(v, err)
				}
			}
		})
	}
}
