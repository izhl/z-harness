package core_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

func TestAudit28Budget(t *testing.T) {
	for _, name := range []string{
		"valid-stop", "valid-length", "tool-invalid", "tool-invalid-sse",
		"tool-array", "tool-array-sse", "tool-array-small", "tool-array-small-sse",
		"tool-invalid-total", "chunked-sse-cross", "chunked-sse-cross-buffer", "chunked-sse-cross-filter",
		"tool-invalid-filter", "known-over", "chunked-exact", "chunked-over",
		"chunked-over-filter", "chunked-over-buffer",
	} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			var posts, tools atomic.Int32
			cross := strings.HasPrefix(name, "chunked-sse-cross")
			stream := strings.HasSuffix(name, "-sse") || cross
			small := strings.HasPrefix(name, "tool-array-small")
			msg := `"content":"example"`
			finish := "stop"
			key := "message"
			if stream {
				key = "delta"
			}
			switch name {
			case "valid-length":
				finish = "length"
			case "tool-invalid", "tool-invalid-sse", "tool-invalid-filter", "tool-array", "tool-array-sse", "tool-array-small", "tool-array-small-sse", "tool-invalid-total":
				msg = `"content":"call","tool_calls":[{"index":0,"id":"c","type":"function","function":{"name":"lookup","arguments":"{"}}]`
				finish = "tool_calls"
			}
			if strings.HasPrefix(name, "tool-array") {
				msg = strings.ReplaceAll(msg, `"arguments":"{"`, `"arguments":"[]"`)
			}
			choice := fmt.Sprintf(`{"%s":{"role":"assistant",%s},"finish_reason":"%s"}`, key, msg, finish)
			usage := `{"prompt_tokens":600,"completion_tokens":2,"total_tokens":602}`
			if small {
				usage = `{"prompt_tokens":12,"completion_tokens":2,"total_tokens":14}`
			}
			if name == "tool-invalid-total" {
				usage = `{"prompt_tokens":600,"completion_tokens":2,"total_tokens":603}`
			}
			body := fmt.Sprintf(`{"id":"cmpl-1","choices":[%s],"usage":%s}`, choice, usage)
			if stream {
				body = fmt.Sprintf("data: {\"id\":\"cmpl-1\",\"choices\":[%s]}\n\ndata: {\"id\":\"cmpl-1\",\"choices\":[],\"usage\":%s}\n\ndata: [DONE]\n\n", choice, usage)
			}
			var limit int64
			chunked := strings.HasPrefix(name, "chunked-")
			if chunked || name == "known-over" {
				limit = int64(len(body)) - 1
			}
			if name == "chunked-exact" {
				limit++
			}
			if cross {
				limit = int64(strings.Index(body, "\n\n") + 1)
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				posts.Add(1)
				if stream {
					w.Header().Set("Content-Type", "text/event-stream")
				}
				if chunked {
					w.WriteHeader(200)
					w.(http.Flusher).Flush()
				}
				fmt.Fprint(w, body)
			}))
			defer srv.Close()
			cfg := options(t)
			cfg.Offline = false
			cfg.HTTP = &ports.HTTPOptions{Endpoint: srv.URL + "/chat", Model: "local", Stream: stream, MaxResponseBytes: limit}
			cfg.MaxTokens = 8
			cfg.TokenBudget = 590
			cfg.Window = ports.Window{MaxBytes: 4096, ByteUpperBound: true}
			if finish == "tool_calls" {
				cfg.Tools = []ports.ToolSpec{{Definition: ports.ToolDefinition{Name: "lookup", Schema: json.RawMessage(`{"type":"object"}`)}, Version: "1", Class: ports.ReadOnly, Execute: func(context.Context, json.RawMessage) (string, error) { tools.Add(1); return "ok", nil }}}
				cfg.Policy = func(context.Context, ports.TenantID, ports.SessionID, ports.ToolCall) error { return nil }
			}
			switch name {
			case "tool-invalid-filter", "chunked-over-filter", "chunked-sse-cross-filter":
				cfg.FilterFrame = func(context.Context, string) (string, error) { return "", ports.ErrDenied }
			case "chunked-over-buffer", "chunked-sse-cross-buffer":
				cfg.BufferBytes = 1
				cfg.FilterOutput = func(_ context.Context, s string) (string, error) { return s, nil }
			}
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			ack, err := h.Inject(ctx, "one", ports.InboxEntry{Text: "ok"})
			v := replay(t, rt)
			ev := budgetEvents(t, h, v.LastSeq)
			reason := ""
			if list := ev["request/failed"]; len(list) > 0 {
				reason = list[0].Reason
			}
			frame := ""
			if list := ev["assistant/frame-committed"]; len(list) > 0 {
				frame = list[0].Result
			}
			t.Logf("status=%s err=%v reason=%s reserved=%d charged=%d estimated=%d variance=%d posts=%d tools=%d frames=%q interrupted=%d body=%d limit=%d", ack.Status, err, reason, ev["budget/reserved"][0].Tokens, v.ChargedTokens, v.EstimatedAttempts, len(ev["budget/reconciliation-required"]), posts.Load(), tools.Load(), frame, len(ev["assistant/message-interrupted"]), len(body), limit)
			if limit > 0 && int64(len(body)) > limit {
				if reason != "response_too_large" || frame != "" || posts.Load() != 1 || len(ev["budget/settled"]) != 1 {
					t.Error("over-limit unit committed or misclassified")
				}
				return
			}
			if name == "tool-invalid-total" {
				if v.EstimatedAttempts != 1 || v.ChargedTokens != ev["budget/reserved"][0].Tokens || len(ev["budget/reconciliation-required"]) != 0 || tools.Load() != 0 {
					t.Fatal("untrustworthy usage adopted")
				}
				return
			}
			if small {
				if err == nil || v.Status != ports.Failed || v.EstimatedAttempts != 0 || v.ChargedTokens != 14 || len(ev["budget/settled"]) != 1 || len(ev["budget/reconciliation-required"]) != 0 || tools.Load() != 0 {
					t.Fatal("invalid arguments must not discard valid usage within reservation")
				}
				return
			}
			if name == "chunked-exact" && frame != "example" {
				t.Fatal("valid boundary frame missing")
			}
			if err = rt.Close(ctx); err != nil {
				t.Fatal(err)
			}
			rt = runtimeFor(t, cfg)
			h, err = rt.Resume(ctx, session.TenantID, session.SessionID)
			if err != nil {
				t.Fatal(err)
			}
			ack, err = h.Inject(ctx, "two", ports.InboxEntry{Text: "next"})
			t.Logf("second status=%s err=%v posts=%d", ack.Status, err, posts.Load())
			if posts.Load() != 1 || v.EstimatedAttempts != 0 || v.ChargedTokens != 602 || v.Status != ports.NeedsVerification || len(ev["budget/reconciliation-required"]) != 1 || tools.Load() != 0 {
				t.Error("trusted usage dropped or next dispatch not blocked")
			}
		})
	}
}
