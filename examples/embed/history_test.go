package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

// 独立验收可将合成记录留在新建的临时目录，供旧版程序尝试恢复。
var historyDir = flag.String("history-dir", "", "导出加密兼容样例的临时目录，必须不存在")

// 只依赖公开接口。第二轮观察的是原生 HTTP 实际发送的工具消息。
func TestExternalHistory(t *testing.T) {
	dir := *historyDir
	if dir == "" {
		dir = t.TempDir()
	} else if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	const original = 8192
	content := strings.Repeat("x", original)
	var requests, executions atomic.Int32
	server := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		number := requests.Add(1)
		if number == 1 {
			fmt.Fprint(w, `{"choices":[{"finish_reason":"tool_calls","message":{"role":"assistant","tool_calls":[{"id":"lookup","type":"function","function":{"name":"count_books","arguments":"{}"}}]}}],"usage":{"prompt_tokens":12,"completion_tokens":8}}`)
			return
		}
		checkVisibleTool(t, r, content, number == 3)
		fmt.Fprint(w, `{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":22,"completion_tokens":6}}`)
	})
	opts := options(dir, server)
	opts.TenantID, opts.Subject = "local", "local"
	opts.MaxToolResultBytes = 2 * original
	opts.Context = ports.ContextOptions{ExcerptBytes: 128, KeepRecent: 1}
	var revoked atomic.Bool
	opts.AuthorizeContext = func(_ context.Context, access ports.ContextAccess) error {
		if revoked.Load() && access.Operation == "read" {
			return ports.ErrDenied
		}
		if access.TenantID == "local" && access.Subject == "local" {
			return nil
		}
		return ports.ErrDenied
	}
	opts.AuthorizeControl = func(_ context.Context, cmd ports.ControlCommand) error {
		if cmd.Kind != ports.Fork {
			return ports.ErrDenied
		}
		return nil
	}
	opts.Policy = func(_ context.Context, _ ports.TenantID, _ ports.SessionID, call ports.ToolCall) error {
		if call.Name != "count_books" {
			return ports.ErrDenied
		}
		return nil
	}
	opts.Tools[0].Execute = func(context.Context, json.RawMessage) (string, error) {
		executions.Add(1)
		return content, nil
	}
	branchAndRestore(t, opts, content, &revoked)
	if requests.Load() != 3 || executions.Load() != 1 {
		t.Fatalf("请求 %d 次，工具 %d 次", requests.Load(), executions.Load())
	}
}

func checkVisibleTool(t *testing.T, r *http.Request, original string, shortened bool) {
	t.Helper()
	var request struct{ Messages []ports.Message }
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		t.Error(err)
		return
	}
	for _, m := range request.Messages {
		if m.Role == "tool" && m.ToolCallID == "lookup" {
			if shortened && len(m.Content) < len(original) && m.Content != "" ||
				!shortened && m.Content == original {
				return
			}
		}
	}
	t.Errorf("发送报文中缺少配对工具结果，预期缩减 %v", shortened)
}

func branchAndRestore(t *testing.T, opts api.Options, content string, revoked *atomic.Bool) {
	t.Helper()
	ctx := testContext(t)
	rt := openRuntime(t, opts)
	const parent = "history"
	h, err := rt.Create(ctx, ports.CreateOptions{TenantID: opts.TenantID, SessionID: parent})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []ports.CommandID{"query", "confirm"} {
		receipt, err := h.Inject(ctx, id, ports.InboxEntry{Text: string(id)})
		if err != nil || receipt.Output != "ok" {
			t.Fatalf("命令 %s 未完成 %+v %v", id, receipt, err)
		}
	}
	old, err := h.Subscribe(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	if err := h.Dispose(ctx); err != nil {
		t.Fatal(err)
	}
	view, err := rt.Replay(ctx, opts.TenantID, parent)
	if err != nil || len(view.Messages) != 6 || view.Messages[2].Content != content ||
		len(view.Context.Messages) != 6 || view.Context.Version == 0 || view.Context.References[2] == "" ||
		!strings.Contains(view.Context.Messages[2].Content, view.Context.References[2]) {
		t.Fatalf("整理后历史或引用不完整 %v", err)
	}
	revoked.Store(true)
	if leaked, err := rt.Replay(ctx, opts.TenantID, parent); !errors.Is(err, ports.ErrDenied) || len(leaked.Messages) != 0 {
		t.Fatalf("撤权后回放 %v", err)
	}
	if e, err := old.Next(ctx); !errors.Is(err, ports.ErrDenied) || len(e.Payload) > 0 {
		t.Fatalf("撤权后旧订阅 %v", err)
	}
	revoked.Store(false)
	child, err := rt.SubmitControl(ctx, ports.ControlCommand{
		TenantID: opts.TenantID, SessionID: parent, ID: "fork", Kind: ports.Fork, ThroughSeq: view.LastSeq,
	})
	if err != nil || child.ChildSessionID == "" {
		t.Fatalf("分叉失败 %v", err)
	}
	if err := rt.Close(ctx); err != nil {
		t.Fatal(err)
	}
	rt = openRuntime(t, opts)
	h, err = rt.Resume(ctx, opts.TenantID, parent)
	if err != nil {
		t.Fatal(err)
	}
	revertHistory(t, ctx, rt, h, view, child.ChildSessionID)
}

func revertHistory(t *testing.T, ctx context.Context, rt api.Runtime, h api.AgentHandle, view ports.ReplayView, child ports.SessionID) {
	t.Helper()
	s, err := rt.Replay(ctx, view.TenantID, view.SessionID)
	if err != nil || !reflect.DeepEqual(s.Context, view.Context) {
		t.Fatalf("重启后视图不一致 %v", err)
	}
	editor, ok := h.(api.ContextEditor)
	if !ok {
		t.Fatal("未提供整理能力")
	}
	seq, err := editor.EditContext(ctx, ports.ContextEdit{
		ExpectedSeq: s.LastSeq, BaseVersion: s.Context.Version, RevertsSeq: s.Context.LastEdit,
	})
	if err != nil || seq <= s.LastSeq {
		t.Fatalf("撤回失败 %v", err)
	}
	restored, err := rt.Replay(ctx, view.TenantID, view.SessionID)
	if err != nil || restored.Context.Version <= s.Context.Version ||
		!reflect.DeepEqual(restored.Context.Messages, view.Messages) {
		t.Fatalf("撤回后未恢复原始视图 %v", err)
	}
	fork, err := rt.Replay(ctx, view.TenantID, child)
	if err != nil || fork.Fork == nil || fork.Fork.ThroughSeq != view.LastSeq ||
		!reflect.DeepEqual(fork.Messages, view.Messages) || len(fork.Context.Messages) != len(view.Messages) {
		t.Fatalf("父会话撤回改变了分支种子 %v", err)
	}
	// 子分支继承缩减结果，但不能沿用父分支的取回引用。
	ref := fork.Context.References[2]
	if ref == "" || ref == view.Context.References[2] ||
		fork.Context.Messages[2].Content != strings.Replace(view.Context.Messages[2].Content, view.Context.References[2], ref, 1) {
		t.Fatal("分支视图或引用未正确隔离")
	}
	t.Logf("外部消费方分叉及撤回通过，工具结果 %d → %d → %d 字节",
		len(view.Messages[2].Content), len(view.Context.Messages[2].Content), len(restored.Context.Messages[2].Content))
}
