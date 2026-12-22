package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api/ports"
)

func TestAuditRevocation(t *testing.T) {
	for _, how := range []string{"during-send-return-text", "during-send-return-tool"} {
		t.Run(how, func(t *testing.T) {
			var revoked atomic.Bool
			var toolcount atomic.Int32
			m := &contextModel{}
			o := contextSetup(t, m)
			o.AuthorizeControl = withFork(t).AuthorizeControl
			o.AuthorizeForkSource = func(context.Context, ports.TenantID, ports.ForkOrigin) error {
				if revoked.Load() {
					return ports.ErrDenied
				}
				return nil
			}
			o.Tools[0].Execute = func(context.Context, json.RawMessage) (string, error) {
				if revoked.Load() {
					toolcount.Add(1)
				}
				return "result", nil
			}
			m.respond = func(n int, r ports.ModelRequest) (ports.ModelResponse, error) {
				if n == 2 {
					revoked.Store(true)
					if how == "during-send-return-tool" {
						return callContext("lookup", "{}"), nil
					}
					return ports.ModelResponse{FinishReason: "stop", Content: r.Messages[0].Content}, nil
				}
				return contextDone(), nil
			}
			rt := runtimeFor(t, o)
			h := create(t, rt)
			input(t, h, "private")
			id := submit(t, rt, forkCommand("branch", replay(t, rt).LastSeq)).ChildSessionID
			child, err := rt.Resume(t.Context(), session.TenantID, id)
			if err != nil {
				t.Fatal(err)
			}
			r, e := child.Inject(t.Context(), "child", ports.InboxEntry{Text: "new intent"})
			_, e2 := rt.Replay(t.Context(), session.TenantID, id)
			t.Logf("revoked=%v output=%q callsAfterRevocation=%d status=%s inject=%v replay=%v", revoked.Load(), r.Output, toolcount.Load(), r.Status, e, e2)
			if !revoked.Load() || !errors.Is(e2, ports.ErrDenied) {
				t.Fatal("未进入撤权状态")
			}
			if !errors.Is(e, ports.ErrDenied) || r.Output != "" || toolcount.Load() != 0 || len(m.requests) != 2 {
				t.Error("来源撤权后仍交付结果或派发新工具")
			}
			revoked.Store(false)
			recovered, err := rt.Replay(t.Context(), session.TenantID, id)
			if err != nil || recovered.ChargedTokens == 0 || recovered.Status != ports.Failed || len(recovered.Messages) != 3 {
				t.Fatal("在途尝试必须结算且不能提交已撤权的回答", err, recovered.Status, recovered.ChargedTokens, len(recovered.Messages))
			}
		})
	}
}

// 同一个订阅的第二条事件已在内存中，仍需重新核对所有祖先。
func TestNestedDelivery(t *testing.T) {
	for _, kind := range []string{"revoke", "remove", "replace-key", "overwrite", "concurrent"} {
		t.Run(kind, func(t *testing.T) {
			ctx := t.Context()
			cfg := withFork(t)
			var revoked atomic.Bool
			cfg.AuthorizeForkSource = func(_ context.Context, _ ports.TenantID, f ports.ForkOrigin) error {
				if f.SourceSessionID == session.SessionID && revoked.Load() {
					return ports.ErrDenied
				}
				return nil
			}
			rt := runtimeFor(t, cfg)
			root := create(t, rt)
			input(t, root, "first")
			cmd := forkCommand("branch-one", replay(t, rt).LastSeq)
			id := submit(t, rt, cmd).ChildSessionID
			middle, err := rt.Resume(ctx, session.TenantID, id)
			if err != nil {
				t.Fatal(err)
			}
			input(t, middle, "second")
			v, err := rt.Replay(ctx, session.TenantID, id)
			if err != nil {
				t.Fatal(err)
			}
			cmd.SessionID, cmd.ID, cmd.ThroughSeq = id, "branch-two", v.LastSeq
			id = submit(t, rt, cmd).ChildSessionID
			child, err := rt.Resume(ctx, session.TenantID, id)
			if err != nil {
				t.Fatal(err)
			}
			sub, err := child.Subscribe(ctx, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer sub.Close()
			if _, err = sub.Next(ctx); err != nil {
				t.Fatal(err)
			}
			// 先交还祖先写租约，故障只作用于后续读路径。
			if kind != "concurrent" {
				if err = root.Dispose(ctx); err != nil {
					t.Fatal(err)
				}
			}
			path := filepath.Join(cfg.DataDir, "sessions", "demo", "test.jsonl")
			switch kind {
			case "concurrent":
				var wg sync.WaitGroup
				for range 4 {
					wg.Add(1)
					go func() {
						defer wg.Done()
						q, e := child.Subscribe(ctx, 0)
						if e != nil {
							t.Error(e)
							return
						}
						defer q.Close()
						for i := 1; i <= 2; i++ {
							ev, e := q.Next(ctx)
							if e != nil || int(ev.Seq) != i {
								t.Error(e)
								return
							}
						}
					}()
				}
				input(t, root, "later")
				wg.Wait()
				return
			case "revoke":
				revoked.Store(true)
			case "remove":
				err = os.Remove(path)
			case "replace-key":
				err = os.WriteFile(filepath.Join(cfg.KeyDir, "demo", "test.key"), make([]byte, 32), 0600)
			case "overwrite":
				data, e := os.ReadFile(path)
				if e != nil {
					t.Fatal(e)
				}
				data[0] ^= 1
				err = os.WriteFile(path, data, 0600)
			}
			if err != nil {
				t.Fatal(err)
			}
			if ev, err := sub.Next(ctx); err == nil || ev.Seq != 0 {
				t.Fatal("cached delivery", err)
			}
			if _, err := rt.Replay(ctx, session.TenantID, id); err == nil {
				t.Fatal("replay")
			}
			if _, err := child.Inject(ctx, "late", ports.InboxEntry{Text: "x"}); err == nil {
				t.Fatal("inject")
			}
		})
	}
}

type revokedStream struct {
	contextModel
	denied atomic.Bool
}

func (m *revokedStream) SendDeltas(_ context.Context, _ json.RawMessage, start func() error, delta func(string) error) (ports.ModelResponse, error) {
	if err := start(); err != nil {
		return ports.ModelResponse{}, err
	}
	if len(m.requests) == 0 {
		m.requests = append(m.requests, ports.ModelRequest{})
		return contextDone(), nil
	}
	m.denied.Store(true)
	return ports.ModelResponse{}, delta("private")
}

func TestBranchFrameGuard(t *testing.T) {
	ctx := t.Context()
	cfg := withFork(t)
	m := &revokedStream{}
	cfg.Model, cfg.Offline = m, false
	cfg.FilterFrame = func(_ context.Context, text string) (string, error) {
		if strings.Contains(text, "private") {
			t.Error("已撤权的帧进入过滤器")
		}
		return text, nil
	}
	cfg.AuthorizeForkSource = func(context.Context, ports.TenantID, ports.ForkOrigin) error {
		if m.denied.Load() {
			return ports.ErrDenied
		}
		return nil
	}
	rt := runtimeFor(t, cfg)
	input(t, create(t, rt), "parent")
	id := submit(t, rt, forkCommand("fork", replay(t, rt).LastSeq)).ChildSessionID
	h, err := rt.Resume(ctx, session.TenantID, id)
	if err != nil {
		t.Fatal(err)
	}
	r, err := h.Inject(ctx, "child", ports.InboxEntry{Text: "ask"})
	if r.Output != "" || !errors.Is(err, ports.ErrDenied) {
		t.Fatal(r, err)
	}
}

func TestDispatchReadback(t *testing.T) {
	m := &contextModel{respond: func(_ int, _ ports.ModelRequest) (ports.ModelResponse, error) { return contextDone(), nil }}
	cfg := contextSetup(t, m)
	var changed atomic.Bool
	cfg.Observer = contextObserver(func(o ports.Observation) {
		if o.Type == "request/attempt-started" && changed.CompareAndSwap(false, true) {
			p := filepath.Join(cfg.DataDir, "sessions", "demo", "test.jsonl")
			data, err := os.ReadFile(p)
			if err != nil {
				t.Error(err)
				return
			}
			data[len(data)-3] ^= 1
			if err = os.WriteFile(p, data, 0600); err != nil {
				t.Error(err)
			}
		}
	})
	rt, err := core.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	// 损坏的句柄会异步从运行时注销。直接核验句柄的错误，避免依赖清理协程的调度。
	defer func() {
		if err := rt.Close(context.Background()); err != nil && !errors.Is(err, ports.ErrCorrupt) {
			t.Error(err)
		}
	}()
	h := create(t, rt)
	_, err = h.Inject(t.Context(), "tamper", ports.InboxEntry{Text: "ask"})
	if !changed.Load() || !errors.Is(err, ports.ErrCorrupt) || len(m.requests) != 0 {
		t.Fatal(err, len(m.requests))
	}
	if err := h.Dispose(t.Context()); !errors.Is(err, ports.ErrCorrupt) {
		t.Fatal("损坏的写租约未报告错误", err)
	}
	if _, err := rt.Replay(t.Context(), session.TenantID, session.SessionID); !errors.Is(err, ports.ErrCorrupt) {
		t.Fatal("已损坏的持久记录不能回放", err)
	}
}

// 派发意图已经落盘，工具尚未执行。撤权不能等待下一次模型调用才生效。
func TestToolDispatchGuard(t *testing.T) {
	m := &contextModel{respond: func(n int, _ ports.ModelRequest) (ports.ModelResponse, error) {
		if n == 2 {
			return callContext("lookup", "{}"), nil
		}
		return contextDone(), nil
	}}
	cfg := contextSetup(t, m)
	cfg.AuthorizeControl = withFork(t).AuthorizeControl
	var revoked atomic.Bool
	cfg.AuthorizeForkSource = func(context.Context, ports.TenantID, ports.ForkOrigin) error {
		if revoked.Load() {
			return ports.ErrDenied
		}
		return nil
	}
	var executed atomic.Int32
	cfg.Tools[0].Execute = func(context.Context, json.RawMessage) (string, error) { executed.Add(1); return "data", nil }
	cfg.Observer = contextObserver(func(o ports.Observation) {
		if o.Type == "tool/dispatch-recorded" {
			revoked.Store(true)
		}
	})
	rt := runtimeFor(t, cfg)
	input(t, create(t, rt), "parent")
	id := submit(t, rt, forkCommand("fork", replay(t, rt).LastSeq)).ChildSessionID
	h, err := rt.Resume(t.Context(), session.TenantID, id)
	if err != nil {
		t.Fatal(err)
	}
	r, err := h.Inject(t.Context(), "child", ports.InboxEntry{Text: "ask"})
	if !revoked.Load() || executed.Load() != 0 || len(m.requests) != 2 || r.Output != "" || !errors.Is(err, ports.ErrDenied) {
		t.Fatal(r, err, executed.Load())
	}
}
