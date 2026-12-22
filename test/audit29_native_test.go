package core_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/izhl/z-harness/api/ports"
)

// 固定已知长度，压缩包比原文长；并保留正常未压缩响应和等长对照。
func TestAudit29ResponseLimits(t *testing.T) {
	const text = `{"choices":[{"message":{"role":"assistant","content":"accepted"},"finish_reason":"stop"}],"usage":{"prompt_tokens":12,"completion_tokens":2}}`
	const sse = "event: error\ndata: {\"error\":\"over the limit\"}\n\n"
	var compressed bytes.Buffer
	writer, err := gzip.NewWriterLevel(&compressed, gzip.NoCompression)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = writer.Write([]byte(text)); err != nil {
		t.Fatal(err)
	}
	if err = writer.Close(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name              string
		status, limit     int
		gz, stream, exact bool
	}{
		{"plain", 200, len(text) - 1, false, false, false},
		{"plain_exact", 200, len(text), false, false, true},
		{"gzip", 200, len(text), true, false, false},
		{"gzip_exact", 200, compressed.Len(), true, false, true},
		{"gzip429", 429, len(text), true, false, false},
		{"gzip503", 503, len(text), true, false, false},
		{"sse_error", 200, len(sse) - 1, false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var posts, filters atomic.Int32
			body := []byte(text)
			if tc.gz {
				body = compressed.Bytes()
			}
			if tc.stream {
				body = []byte(sse)
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				posts.Add(1)
				if tc.gz {
					w.Header().Set("Content-Encoding", "gzip")
				}
				if tc.stream {
					w.Header().Set("Content-Type", "text/event-stream")
					w.(http.Flusher).Flush()
				} else {
					w.Header().Set("Content-Length", strconv.Itoa(len(body)))
					w.WriteHeader(tc.status)
				}
				w.Write(body)
			}))
			defer srv.Close()
			cfg := options(t)
			cfg.Offline = false
			cfg.HTTP = &ports.HTTPOptions{Endpoint: srv.URL + "/chat", Model: "local", Stream: tc.stream, MaxResponseBytes: int64(tc.limit)}
			cfg.MaxTokens, cfg.MaxAttempts, cfg.TokenBudget, cfg.RetryDelay = 8, 2, 590, time.Nanosecond
			cfg.Window = ports.Window{MaxBytes: 4096, ByteUpperBound: true}
			cfg.FilterFrame = func(_ context.Context, s string) (string, error) { filters.Add(1); return s, nil }
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			receipt, err := h.Inject(t.Context(), "one", ports.InboxEntry{Text: "ask"})
			v := replay(t, rt)
			ev := budgetEvents(t, h, v.LastSeq)
			reason := ""
			if f := ev["request/failed"]; len(f) > 0 {
				reason = f[0].Reason
			}
			t.Logf("status=%d bytes=%d limit=%d posts=%d callbacks=%d frames=%d reason=%s charged=%d estimates=%d output=%q err=%v", tc.status, len(body), tc.limit, posts.Load(), filters.Load(), len(ev["assistant/frame-committed"]), reason, v.ChargedTokens, v.EstimatedAttempts, receipt.Output, err)
			if tc.exact {
				if err != nil || posts.Load() != 1 || receipt.Output != "accepted" || v.ChargedTokens != 14 || v.EstimatedAttempts != 0 {
					t.Error("等长响应未通过")
				}
				return
			}
			if !errors.Is(err, ports.ErrModelTooLarge) || reason != "response_too_large" || posts.Load() != 1 || filters.Load() != 0 || len(ev["assistant/frame-committed"]) != 0 || v.EstimatedAttempts != 1 || len(ev["budget/settled"]) != 1 {
				t.Error("超限分类、交付或重试不符合 §6.2")
			}
		})
	}
}

// “未声明”与“明确声明不同的响应 ID”应区分，不能把串流尾帧的计量记入当前尝试。
func TestAudit29ResponseIDs(t *testing.T) {
	for _, tc := range []struct {
		name, id1, id2 string
		trusted        bool
	}{
		{"same", "one", "one", true},
		{"different", "one", "two", false},
		{"empty_tail", "one", "", false},
		{"empty_terminal", "", "one", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var posts atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				posts.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprintf(w, "data: {\"id\":%q,\"choices\":[{\"delta\":{\"content\":\"first\"},\"finish_reason\":\"stop\"}]}\n\ndata: {\"id\":%q,\"choices\":[],\"usage\":{\"prompt_tokens\":600,\"completion_tokens\":2,\"total_tokens\":602}}\n\ndata: [DONE]\n\n", tc.id1, tc.id2)
			}))
			defer srv.Close()
			cfg := options(t)
			cfg.Offline = false
			cfg.HTTP = &ports.HTTPOptions{Endpoint: srv.URL + "/chat", Model: "local", Stream: true}
			cfg.MaxTokens, cfg.MaxAttempts, cfg.TokenBudget = 8, 1, 590
			cfg.Price = ports.Price{Currency: "USD", Source: "fixture", InputMicros: 1, OutputMicros: 3}
			cfg.Window = ports.Window{MaxBytes: 4096, ByteUpperBound: true}
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			_, err := h.Inject(t.Context(), "one", ports.InboxEntry{Text: "ask"})
			v := replay(t, rt)
			ev := budgetEvents(t, h, v.LastSeq)
			reserved := ev["budget/reserved"][0].Tokens
			if e := rt.Close(t.Context()); e != nil {
				t.Fatal(e)
			}
			rt = runtimeFor(t, cfg)
			h, e := rt.Resume(t.Context(), session.TenantID, session.SessionID)
			if e != nil {
				t.Fatal(e)
			}
			_, _ = h.Inject(t.Context(), "one", ports.InboxEntry{Text: "ask"})
			after := replay(t, rt)
			t.Logf("ids=%q/%q status=%s reserved=%d charged=%d cost=%d estimates=%d variance=%d after=%d posts=%d err=%v", tc.id1, tc.id2, v.Status, reserved, v.ChargedTokens, v.CostMicros, v.EstimatedAttempts, len(ev["budget/reconciliation-required"]), after.ChargedTokens, posts.Load(), err)
			if after.ChargedTokens != v.ChargedTokens || posts.Load() != 1 || len(ev["budget/settled"]) != 1 {
				t.Fatal("重投重复派发或扣费")
			}
			if tc.trusted {
				if v.ChargedTokens != 602 || v.EstimatedAttempts != 0 || v.Status != ports.NeedsVerification {
					t.Fatal("相同 ID 未按实结算")
				}
			} else if v.ChargedTokens != reserved || v.EstimatedAttempts != 1 || v.Status == ports.NeedsVerification || !errors.Is(err, ports.ErrModelProtocol) {
				t.Error("采用了响应 ID 不一致的计量")
			}
		})
	}
}
