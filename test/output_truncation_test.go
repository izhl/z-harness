package core_test

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

// 同样的 length 终态，分别由正文、终帧工具和前帧工具触发。未闭合的响应不采信用量。
func TestOutputTruncation(t *testing.T) {
	const (
		text   = `{"content":"hidden"}`
		tool   = `{"tool_calls":[{"index":0,"id":"c","type":"function","function":{"name":"lookup","arguments":"{}"}}]}`
		usage  = `"usage":{"prompt_tokens":12,"completion_tokens":8,"total_tokens":20}`
		prefix = `data: {"choices":[{"delta":{"content":"safe"}}]}` + "\n\n"
		tail   = `data: {"choices":[],` + usage + "}\n\n"
		done   = "data: [DONE]\n\n"
	)
	reply := func(msg, finish string) string {
		return fmt.Sprintf(`{"choices":[{"message":%s,"finish_reason":%s}],%s}`, msg, finish, usage)
	}
	frame := func(msg, finish string) string {
		return fmt.Sprintf(`data: {"choices":[{"delta":%s,"finish_reason":%s}]}`+"\n\n", msg, finish)
	}
	length := frame(`{"content":"hidden tool_calls","tool_calls":[]}`, `"length"`)
	for _, tc := range []struct {
		name, body, reason string
		trusted            bool
	}{
		{"text", reply(text, `"length"`), "output_truncated", true},
		{"no_usage", `{"choices":[{"message":{"content":"hidden"},"finish_reason":"length"}]}`, "output_truncated", false},
		{"tool", reply(tool, `"length"`), "TOOL_ARGS_TRUNCATED", true},
		{"missing_finish", reply(text, "null"), "response_incomplete", false},
		{"text_sse", prefix + length + tail + done, "output_truncated", true},
		{"tool_sse", prefix + frame(tool, `"length"`) + tail + done, "TOOL_ARGS_TRUNCATED", true},
		{"prior_tool_sse", prefix + frame(tool, "null") + length + tail + done, "TOOL_ARGS_TRUNCATED", true},
		{"missing_finish_sse", prefix + done, "response_incomplete", false},
		{"stop_without_done_sse", frame("{}", `"stop"`) + tail, "response_incomplete", false},
		{"open_tool_array_sse", `data: {"choices":[{"delta":{"tool_calls":[ `, "response_incomplete", false},
		{"missing_done_sse", prefix + length + tail, "response_incomplete", false},
		{"partial_tool_sse", prefix + `data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{`, "TOOL_ARGS_TRUNCATED", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			stream := strings.HasPrefix(tc.body, "data:")
			var posts atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				posts.Add(1)
				if stream {
					w.Header().Set("Content-Type", "text/event-stream")
				}
				fmt.Fprint(w, tc.body)
			}))
			defer srv.Close()
			var names []string
			if tc.reason == "TOOL_ARGS_TRUNCATED" {
				names = []string{"lookup"}
			}
			cfg, tools := approvalConfig(t, names...)
			for i := range cfg.Tools {
				cfg.Tools[i].RequiresApproval = false
			}
			cfg.Model = nil
			cfg.HTTP = &ports.HTTPOptions{Endpoint: srv.URL + "/chat", Model: "local", Stream: stream}
			cfg.MaxTokens = 8
			cfg.Price = ports.Price{InputMicros: 1, OutputMicros: 2, Currency: "USD", Source: "test"}
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			q := ports.InboxEntry{Text: "ask"}
			ack, err := h.Inject(ctx, "one", q)
			if !errors.Is(err, ports.ErrModelTruncated) || errors.Is(err, ports.ErrModelTransport) || ack.Ack != "executed" || ack.Status != ports.Failed || ack.Output != "" {
				t.Fatal(ack, err)
			}
			if errors.Is(err, ports.ErrModelOutputLimit) != (tc.reason == "output_truncated") ||
				errors.Is(err, ports.ErrToolArgsTruncated) != (tc.reason == "TOOL_ARGS_TRUNCATED") {
				t.Fatal("wrong truncation error", err)
			}
			v := replay(t, rt)
			ev := budgetEvents(t, h, v.LastSeq)
			one := func(kind string) event.Data {
				t.Helper()
				if len(ev[kind]) != 1 {
					t.Fatalf("%s count %d", kind, len(ev[kind]))
				}
				return ev[kind][0]
			}
			attempt := one("request/dispatched").Attempt
			for _, kind := range []string{"request/failed", "request/attempt-ended", "turn/ended"} {
				d := one(kind)
				if d.Reason != tc.reason || d.Retry || kind != "turn/ended" && d.Attempt != attempt {
					t.Errorf("%s reason=%q want=%q retry=%t", kind, d.Reason, tc.reason, d.Retry)
				}
			}
			if len(ev["assistant/message-committed"])+len(ev["tool/call-declared"])+len(ev["tool/dispatch-recorded"]) != 0 || v.Pending != nil || tools.Load() != 0 {
				t.Fatal("published incomplete answer or tool")
			}
			if strings.HasPrefix(tc.body, prefix) {
				anchor := one("assistant/message-interrupted")
				if one("assistant/frame-committed").Result != "safe" || anchor.Result != "safe" || anchor.Reason != tc.reason || len(v.Messages) != 2 || v.Messages[1].Content != "safe" {
					t.Errorf("unexpected prefix or cause %q %q", anchor.Result, anchor.Reason)
				}
			} else if len(ev["assistant/frame-committed"])+len(ev["assistant/message-interrupted"]) != 0 || len(v.Messages) != 1 {
				t.Error("unconfirmed body delivered")
			}
			charged := one("budget/settled")
			reserved := one("budget/reserved")
			if charged.Attempt != attempt || charged.Estimated == tc.trusted || charged.Tokens != v.ChargedTokens || charged.Cost != v.CostMicros ||
				tc.trusted && (charged.Tokens != 20 || charged.Cost != 28) || !tc.trusted && (charged.Tokens != reserved.Tokens || charged.Cost != reserved.Cost) {
				t.Fatal("wrong settlement", charged)
			}
			if tc.name == "text_sse" || tc.name == "missing_finish" {
				rejectBrokenFailure(t, cfg.Log, "request/attempt-ended", func(d *event.Data) { d.Reason = "TOOL_ARGS_TRUNCATED" })
			}
			if err := h.Dispose(ctx); err != nil {
				t.Fatal(err)
			}
			v = replay(t, rt)
			if err := rt.Close(ctx); err != nil {
				t.Fatal(err)
			}
			rt = runtimeFor(t, cfg)
			if again := replay(t, rt); !reflect.DeepEqual(again, v) || again.Receipts["one"] != ack {
				t.Fatal("replay changed")
			}
			h, err = rt.Resume(ctx, session.TenantID, session.SessionID)
			if err != nil {
				t.Fatal(err)
			}
			again, err := h.Inject(ctx, "one", q)
			if err != nil || again != ack || posts.Load() != 1 || tools.Load() != 0 || replay(t, rt).ChargedTokens != charged.Tokens {
				t.Fatal(again, err, posts.Load())
			}
		})
	}
}

// 适配器直接返回 length 时同样按工具证据分类，不改变外部异常计量契约。
func TestAdapterTruncationReason(t *testing.T) {
	for _, tc := range []struct {
		name, finish, reason string
		tool                 bool
	}{
		{"text", "length", "output_truncated", false},
		{"tool", "length", "TOOL_ARGS_TRUNCATED", true},
		{"missing_finish", "", "response_incomplete", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &contextModel{respond: func(int, ports.ModelRequest) (ports.ModelResponse, error) {
				r := contextDone()
				if tc.tool {
					r = callContext("lookup", "{}")
				}
				r.FinishReason = tc.finish
				return r, nil
			}}
			rt := runtimeFor(t, contextSetup(t, m))
			h := create(t, rt)
			ack, err := h.Inject(t.Context(), "one", ports.InboxEntry{Text: "ask"})
			ev := budgetEvents(t, h, replay(t, rt).LastSeq)
			failed := ev["request/failed"]
			if !errors.Is(err, ports.ErrModelTruncated) || ack.Status != ports.Failed || len(m.requests) != 1 ||
				len(failed) != 1 || failed[0].Reason != tc.reason || len(ev["tool/call-declared"])+len(ev["assistant/frame-committed"]) != 0 {
				t.Fatal(ack, err, failed)
			}
		})
	}
}
