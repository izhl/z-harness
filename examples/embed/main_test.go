package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func testServer(t *testing.T, h http.HandlerFunc) string {
	t.Helper()
	s := httptest.NewServer(h)
	t.Cleanup(s.Close)
	return s.URL
}

func openRuntime(t *testing.T, opts api.Options) api.Runtime {
	t.Helper()
	rt, err := core.New(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := rt.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return rt
}

func create(t *testing.T, ctx context.Context, rt api.Runtime) api.AgentHandle {
	t.Helper()
	handle, err := rt.Create(ctx, session)
	if err != nil {
		t.Fatal(err)
	}
	return handle
}

// 从公开订阅比较请求正文、声明顺序与持久结果。传输凭据不得进入业务载荷。
func checkLedger(t *testing.T, ctx context.Context, h api.AgentHandle, last ports.EventSeq, wire <-chan []byte, key string, dispatches int) {
	t.Helper()
	sub, err := h.Subscribe(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	var events []string
	for seq := ports.EventSeq(1); seq <= last; seq++ {
		ev, err := sub.Next(ctx)
		if err != nil || ev.Seq != seq {
			t.Fatalf("读取账本失败 seq=%d %v", seq, err)
		}
		if bytes.Contains(ev.Payload, []byte(key)) {
			t.Fatal("传输凭据写入事件")
		}
		switch ev.Type {
		case "request/attempt-started":
			var d struct {
				Wire []byte `json:"wire"`
			}
			if json.Unmarshal(ev.Payload, &d) != nil || len(wire) == 0 || !bytes.Equal(d.Wire, <-wire) {
				t.Fatal("请求正文与持久证据不符")
			}
		case "request/dispatched", "tool/dispatch-recorded", "tool/outcome-recorded", "tool/result-committed":
		default:
			continue
		}
		events = append(events, ev.Type)
	}
	expected := []string{"request/attempt-started", "request/dispatched"}
	if dispatches == 1 {
		expected = append(expected, "tool/dispatch-recorded")
	}
	expected = append(expected, "tool/outcome-recorded", "tool/result-committed", "request/attempt-started", "request/dispatched")
	if len(wire) != 0 || !slices.Equal(events, expected) {
		t.Fatalf("账本与实际调用不一致 %v", events)
	}
}

func TestToolAndPolicy(t *testing.T) {
	for _, deny := range []bool{false, true} {
		t.Run(fmt.Sprintf("deny=%t", deny), func(t *testing.T) {
			ctx := testContext(t)
			var calls atomic.Int32
			wire := make(chan []byte, 2)
			key := rand.Text()
			opts := options(t.TempDir(), testServer(t, func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				if err != nil || r.Header.Get("Authorization") != "Bearer "+key || bytes.Contains(body, []byte(key)) ||
					!bytes.Contains(body, []byte(`"additionalProperties":false`)) {
					t.Error("凭据或工具定义传输错误")
				}
				select {
				case wire <- body:
				default:
					t.Error("模型请求超过预期次数")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				r.Body = io.NopCloser(bytes.NewReader(body))
				localModel(w, r)
			}))
			opts.HTTP.APIKey = func(context.Context) (string, error) { return key, nil }
			execute := opts.Tools[0].Execute
			opts.Tools[0].Execute = func(ctx context.Context, args json.RawMessage) (string, error) {
				calls.Add(1)
				return execute(ctx, args)
			}
			if deny {
				opts.Policy = func(context.Context, ports.TenantID, ports.SessionID, ports.ToolCall) error { return ports.ErrDenied }
			}
			rt := openRuntime(t, opts)
			handle := create(t, ctx, rt)
			input := ports.InboxEntry{Text: "书架上有几本书？"}
			receipt, err := handle.Inject(ctx, "q1", input)
			if err != nil || receipt.Status != ports.Completed {
				t.Fatalf("%+v %v", receipt, err)
			}
			if deny {
				if calls.Load() != 0 || !strings.Contains(receipt.Output, "denied") {
					t.Fatalf("工具未被拒绝 %+v", receipt)
				}
			} else if calls.Load() != 1 || receipt.Output != "书架上有 3 本书。" {
				t.Fatalf("工具调用 %d 次 %+v", calls.Load(), receipt)
			}

			view, err := rt.Replay(ctx, session.TenantID, session.SessionID)
			if err != nil || view.Status != ports.Completed || view.Receipts["q1"].Output != receipt.Output {
				t.Fatalf("回放失败 %+v %v", view, err)
			}
			var results int
			for _, m := range view.Messages {
				if m.Role == "tool" {
					results++
					if m.ToolCallID != "call1" || m.Content != receipt.Output {
						t.Fatalf("配对错误 %+v", m)
					}
				}
			}
			if results != 1 || len(wire) != 2 {
				t.Fatalf("工具结果 %d 次，模型请求 %d 次", results, len(wire))
			}
			checkLedger(t, ctx, handle, view.LastSeq, wire, key, int(calls.Load()))
		})
	}
}

// 模型的非成功状态必须可由外部调用方分类，且不能把响应正文带给调用方。
func TestHTTPErrorIdentity(t *testing.T) {
	ctx := testContext(t)
	var requests atomic.Int32
	opts := options(t.TempDir(), testServer(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.Error(w, "provider detail", http.StatusBadRequest)
	}))
	handle := create(t, ctx, openRuntime(t, opts))
	receipt, err := handle.Inject(ctx, "bad-request", ports.InboxEntry{Text: "分类"})
	var status *ports.ModelHTTPError
	if !errors.As(err, &status) || status.StatusCode != http.StatusBadRequest || strings.Contains(err.Error(), "provider detail") ||
		receipt.Status != ports.Failed || requests.Load() != 1 {
		t.Fatalf("HTTP 错误身份或发送次数异常 %v", err)
	}
}

func TestTruncatedToolCall(t *testing.T) {
	ctx := testContext(t)
	var requests, calls atomic.Int32
	opts := options(t.TempDir(), testServer(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		// 即使参数恰好形成完整 JSON，长度截断也必须阻断派发。
		fmt.Fprintln(w, `data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call1","type":"function","function":{"name":"count_books","arguments":"{}"}}]},"finish_reason":"length"}]}`)
		fmt.Fprint(w, "\ndata: [DONE]\n\n")
	}))
	opts.HTTP.Stream = true
	opts.Tools[0].Execute = func(context.Context, json.RawMessage) (string, error) {
		calls.Add(1)
		return "", nil
	}
	rt := openRuntime(t, opts)
	handle := create(t, ctx, rt)
	if receipt, err := handle.Inject(ctx, "truncated", ports.InboxEntry{Text: "检查截断"}); !errors.Is(err, ports.ErrModelTruncated) || receipt.Status != ports.Failed {
		t.Fatalf("错误地处理截断结果 %+v %v", receipt, err)
	}
	view, err := rt.Replay(ctx, session.TenantID, session.SessionID)
	if err != nil || requests.Load() != 1 || calls.Load() != 0 || view.Status == ports.Completed {
		t.Fatalf("截断未阻断 %+v %v", view, err)
	}
	for _, msg := range view.Messages {
		if msg.Role == "tool" || len(msg.ToolCalls) > 0 {
			t.Fatalf("不完整调用进入历史 %+v", msg)
		}
	}
}

func TestNoToolsSubscribeReplayAndClose(t *testing.T) {
	ctx := testContext(t)
	var requests atomic.Int32
	opts := options(t.TempDir(), testServer(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		var req struct {
			Tools []json.RawMessage `json:"tools"`
		}
		if json.NewDecoder(r.Body).Decode(&req) != nil || len(req.Tools) > 0 {
			t.Error("不应发送工具定义")
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"choices":[{"message":{"role":"assistant","content":"你好"},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":1}}`)
	}))
	opts.Tools, opts.Policy = nil, nil
	rt := openRuntime(t, opts)
	handle := create(t, ctx, rt)
	sub, err := handle.Subscribe(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sub.Close() })
	input := ports.InboxEntry{Text: "你好"}
	receipt, err := handle.Inject(ctx, "q1", input)
	if err != nil || receipt.Status != ports.Completed || receipt.Output != "你好" {
		t.Fatalf("%+v %v", receipt, err)
	}
	view, err := rt.Replay(ctx, session.TenantID, session.SessionID)
	if err != nil || view.LastSeq == 0 {
		t.Fatalf("%+v %v", view, err)
	}
	for seq := ports.EventSeq(1); seq <= view.LastSeq; seq++ {
		ev, err := sub.Next(ctx)
		if err != nil || ev.Seq != seq || ev.SessionID != session.SessionID || ev.TenantID != session.TenantID {
			t.Fatalf("订阅事件 %d 失败 %+v %v", seq, ev, err)
		}
	}
	if err := sub.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := sub.Next(ctx); !errors.Is(err, ports.ErrClosed) {
		t.Fatalf("订阅未关闭 %v", err)
	}
	if _, err := handle.Subscribe(ctx, view.LastSeq+1); !errors.Is(err, ports.ErrInvalidCursor) {
		t.Fatalf("非法游标未被拒绝 %v", err)
	}
	continued, err := handle.Subscribe(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer continued.Close()
	if event, err := continued.Next(ctx); err != nil || event.Seq != 2 {
		t.Fatalf("批内续读错误 %v", err)
	}
	if err := rt.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := handle.Inject(ctx, "q2", input); !errors.Is(err, ports.ErrClosed) {
		t.Fatalf("关闭后仍可注入命令 %v", err)
	}

	// 关闭时可追加租约释放事件。新运行时只需数据和密钥即可回放。
	opts.HTTP = nil
	readOnly := openRuntime(t, opts)
	if _, err := readOnly.Resume(ctx, session.TenantID, session.SessionID); !errors.Is(err, ports.ErrSessionReadOnly) {
		t.Fatalf("只读运行时取得写租约 %v", err)
	}
	replay, err := readOnly.Replay(ctx, session.TenantID, session.SessionID)
	if err != nil || replay.LastSeq < view.LastSeq || replay.Receipts["q1"].Output != receipt.Output || requests.Load() != 1 {
		t.Fatalf("离线回放失败 %+v %v", replay, err)
	}
}

func TestCancelRunningModel(t *testing.T) {
	ctx := testContext(t)
	started := make(chan struct{}, 1)
	stopped := make(chan struct{}, 1)
	opts := options(t.TempDir(), testServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		started <- struct{}{}
		select {
		case <-r.Context().Done():
			stopped <- struct{}{}
		case <-ctx.Done():
		}
	}))
	rt := openRuntime(t, opts)
	handle := create(t, ctx, rt)
	finished := make(chan ports.CommandReceipt, 1)
	go func() {
		receipt, _ := handle.Inject(ctx, "active", ports.InboxEntry{Text: "中途取消"})
		finished <- receipt
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("未收到模型请求")
	}
	if _, err := handle.Cancel(ctx, "cancel1", ports.CancelOptions{Target: "active"}); err != nil {
		t.Fatal(err)
	}
	select {
	case receipt := <-finished:
		if receipt.Status != ports.Canceled {
			t.Fatalf("取消结果 %+v", receipt)
		}
	case <-ctx.Done():
		t.Fatal("取消后注入未返回")
	}
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal("模型连接未取消")
	}
	view, err := rt.Replay(ctx, session.TenantID, session.SessionID)
	if err != nil || view.Status != ports.Canceled || view.Receipts["active"].Status != ports.Canceled {
		t.Fatalf("未持久化取消状态 %+v %v", view, err)
	}
}

// Exercise the opt-in through public packages, including a prior tool result
// that must survive correction without another execution.
func TestToolCorrection(t *testing.T) {
	const partial = `{"choices":[{"message":{"tool_calls":[{"function":{"arguments":"{"}}]},"finish_reason":"length"}],"usage":{"prompt_tokens":6,"completion_tokens":4}}`
	for _, mode := range []string{"after_tool", "steps", "cost", "bytes", "deadline", "provider", "variance"} {
		ctx := testContext(t)
		var requests, calls atomic.Int32
		opts := options(t.TempDir(), testServer(t, func(w http.ResponseWriter, r *http.Request) {
			n := requests.Add(1)
			if mode == "after_tool" && n != 2 {
				localModel(w, r)
				return
			}
			if mode == "provider" && n == 2 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			fmt.Fprint(w, partial)
		}))
		opts.CorrectTruncated = true
		opts.Price = ports.Price{OutputMicros: 2, Currency: "USD", Source: "fixture"}
		opts.MaxTokens = 8
		opts.Tools[0].Execute = func(context.Context, json.RawMessage) (string, error) { calls.Add(1); return "three", nil }
		switch mode {
		case "deadline":
			opts.MaxTurnDuration = time.Second
			opts.Discover = func(ctx context.Context, _ ports.TenantID, _ ports.SessionID, step int, _ []ports.ToolDefinition) ([]string, error) {
				if step == 2 {
					<-ctx.Done()
					return nil, ctx.Err()
				}
				return []string{"count_books"}, nil
			}
		case "steps":
			opts.MaxSteps = 1
		case "cost":
			opts.MaxCostMicros = 16
			opts.Window = ports.Window{MaxBytes: 4096, ByteUpperBound: true}
		case "bytes":
			opts.Window = ports.Window{MaxBytes: 450}
		case "variance":
			opts.MaxTokens = 3
		}
		rt := openRuntime(t, opts)
		h := create(t, ctx, rt)
		entry := ports.InboxEntry{Text: "count"}
		receipt, err := h.Inject(ctx, "count", entry)
		view, replayErr := rt.Replay(ctx, session.TenantID, session.SessionID)
		if replayErr != nil || view.Pending != nil {
			t.Fatal(mode, replayErr)
		}
		switch mode {
		case "after_tool":
			if err != nil || receipt.Output != "three" || view.ChargedTokens != 58 || view.CostMicros != 36 ||
				view.Correction == nil || view.Correction.DiscardedStep != 2 || view.Correction.Steps != 3 ||
				calls.Load() != 1 || requests.Load() != 3 {
				t.Fatal(mode, err, view.Status, view.ChargedTokens, view.CostMicros)
			}
			again, err := h.Inject(ctx, "count", entry)
			if err != nil || again != receipt || requests.Load() != 3 || calls.Load() != 1 {
				t.Fatal("repeated effect", err)
			}
		case "provider":
			var status *ports.ModelHTTPError
			if !errors.As(err, &status) || status.StatusCode != 503 || requests.Load() != 2 || view.EstimatedAttempts != 1 {
				t.Fatal("retried correction", err, requests.Load())
			}
		case "variance":
			if view.Status != ports.NeedsVerification || view.Correction != nil || requests.Load() != 1 {
				t.Fatal(mode, view.Status, err)
			}
		default:
			want := ports.ErrLimit
			if mode == "bytes" {
				want = ports.ErrModelTooLarge
			}
			if !errors.Is(err, want) || receipt.Status != ports.Failed || view.ChargedTokens != 10 || view.CostMicros != 8 || requests.Load() != 1 || calls.Load() != 0 {
				t.Fatal(mode, err, view.Status, view.ChargedTokens, requests.Load())
			}
		}
	}
}
