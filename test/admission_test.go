package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

// 先验证小请求本身能完成，再对照大请求失败后的历史、分叉和后续请求。
func TestReviewAdmission(t *testing.T) {
	for _, reason := range []string{"window", "session", "turn", "cost"} {
		t.Run(reason, func(t *testing.T) {
			m := &contextModel{respond: func(int, ports.ModelRequest) (ports.ModelResponse, error) { return contextDone(), nil }}
			cfg := withFork(t)
			cfg.Offline = false
			cfg.Model = m
			cfg.MaxTokens = 8
			cfg.Window = ports.Window{MaxBytes: 4096, ByteUpperBound: true, Revision: "bytes"}
			want := ports.ErrLimit
			switch reason {
			case "window":
				cfg.Window.MaxBytes = 200
				want = ports.ErrModelTooLarge
			case "session":
				cfg.TokenBudget = 200
			case "turn":
				cfg.MaxTurnTokens = 200
			case "cost":
				cfg.MaxCostMicros = 200
				cfg.Price = ports.Price{InputMicros: 1, OutputMicros: 1, Currency: "USD", Source: "synthetic"}
			}
			ctx := t.Context()
			short := ports.InboxEntry{Text: "ok"}
			clean := cfg
			dirs := options(t)
			clean.DataDir, clean.KeyDir = dirs.DataDir, dirs.KeyDir
			ok, err := create(t, runtimeFor(t, clean)).Inject(ctx, "short", short)
			if err != nil || ok.Status != ports.Completed || len(m.requests) != 1 {
				t.Fatal("short alone", err, ok.Status)
			}
			m.requests = nil
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			big := strings.Repeat("x", 500)
			_, err = h.Inject(ctx, "long", ports.InboxEntry{Text: big})
			v := replay(t, rt)
			if !errors.Is(err, want) || len(m.requests) != 0 || v.ChargedTokens != 0 || v.CostMicros != 0 {
				t.Fatal(err, len(m.requests), v.ChargedTokens)
			}
			sub, e := h.Subscribe(ctx, 0)
			if e != nil {
				t.Fatal(e)
			}
			defer sub.Close()
			counts := map[string]int{}
			for range v.LastSeq {
				ev, e := sub.Next(ctx)
				if e != nil {
					t.Fatal(e)
				}
				counts[ev.Type]++
			}
			_, ferr := rt.SubmitControl(ctx, forkCommand("branch-budget", v.LastSeq))
			if !errors.Is(ferr, ports.ErrInvalidCursor) {
				t.Fatal("empty seed", ferr)
			}
			for _, name := range []string{"user/message-accepted", "request/envelope-recorded", "request/attempt-started", "request/dispatched", "budget/reserved", "budget/settled"} {
				if counts[name] != 0 {
					t.Fatal(name, counts[name])
				}
			}
			r, nextErr := h.Inject(ctx, "short", short)
			t.Logf("reason=%s failures=%d history=%d next=%s calls=%d", reason, counts["request/failed"], len(v.Messages), r.Status, len(m.requests))
			if counts["request/failed"] != 1 || len(v.Messages) != 0 || len(v.Inbox) != 0 || nextErr != nil || len(m.requests) != 1 || r.Status != ports.Completed {
				t.Error("首次拒绝不应挤占后续输入或成为子会话历史")
			}
		})
	}
}

// 独立确认人工拒绝后的工具结果能在新运行时回放。
func TestReviewDeclinedTool(t *testing.T) {
	for _, size := range []int{4, 64} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			cfg, writes := approvalConfig(t, "write")
			cfg.MaxToolResultBytes = size
			ctx := t.Context()
			rt, err := core.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			a := pause(t, rt)
			_, runErr := rt.SubmitControl(ctx, control(a, "answer", "write", ports.Reject))
			closeErr := rt.Close(ctx)
			other := runtimeFor(t, cfg)
			v, replayErr := other.Replay(ctx, session.TenantID, session.SessionID)
			_, resumeErr := other.Resume(ctx, session.TenantID, session.SessionID)
			t.Logf("limit=%d toolCalls=%d status=%s control=%v close=%v replay=%v resume=%v", size, writes.Load(), v.Status, runErr, closeErr, replayErr, resumeErr)
			if writes.Load() != 0 || runErr != nil || closeErr != nil || replayErr != nil || resumeErr != nil || v.Status != ports.Completed {
				t.Fail()
			}
		})
	}
}

// 使用 CLI 同样的公开控制和恢复接口，逐层追加一轮并检查种子、命令重投与重启。
func TestReviewForkDepth(t *testing.T) {
	ctx := t.Context()
	cfg := withFork(t)
	rt, err := core.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if rt != nil {
			_ = rt.Close(ctx)
		}
	}()
	h := create(t, rt)
	id := session.SessionID
	for level := 1; level <= 33; level++ {
		input(t, h, fmt.Sprintf("step-%d", level))
		v, err := rt.Replay(ctx, session.TenantID, id)
		if err != nil || len(v.Messages) != level*2 {
			t.Fatal("parent", level, err, len(v.Messages))
		}
		cmd := forkCommand(ports.CommandID(fmt.Sprintf("branch-%d", level)), v.LastSeq)
		cmd.SessionID = id
		child, err := rt.SubmitControl(ctx, cmd)
		if level == 33 {
			t.Logf("depth=%d parentMessages=%d err=%v", level, len(v.Messages), err)
			if !errors.Is(err, ports.ErrLimit) || child.ChildSessionID != "" {
				t.Fatal(child, err)
			}
			break
		}
		if err != nil {
			t.Fatal("fork", level, err)
		}
		if level == 1 || level == 8 || level == 16 || level == 32 {
			again, err := rt.SubmitControl(ctx, cmd)
			if err != nil || again != child {
				t.Fatal("retry", level, err)
			}
			view, err := rt.Replay(ctx, session.TenantID, child.ChildSessionID)
			if err != nil || view.Fork == nil || int(view.Fork.Depth) != level || view.Fork.SeedLength != level*2 || view.ChargedTokens != 0 || !reflect.DeepEqual(view.Messages, v.Messages) {
				t.Fatal("seed", level, err)
			}
			t.Logf("depth=%d seed=%d charge=%d retryEqual=true", level, view.Fork.SeedLength, view.ChargedTokens)
		}
		if err = h.Dispose(ctx); err != nil {
			t.Fatal("dispose", level, err)
		}
		id = child.ChildSessionID
		h, err = rt.Resume(ctx, session.TenantID, id)
		if err != nil {
			t.Fatal("resume", level, err)
		}
	}
	if err = rt.Close(ctx); err != nil {
		t.Fatal(err)
	}
	rt = nil
	fresh := runtimeFor(t, cfg)
	root := replay(t, fresh)
	last, err := fresh.Replay(ctx, session.TenantID, id)
	if err != nil || len(root.Messages) != 2 || len(last.Messages) != 66 || last.Fork == nil || last.Fork.Depth != 32 {
		t.Fatal("restart", len(root.Messages), len(last.Messages), err)
	}
	t.Logf("afterRestart root=%d leaf=%d", len(root.Messages), len(last.Messages))
}

// 两个完整旧组的大小不同。对照保留第一组和两组均能摘录的情况。
func TestReviewGroupChoice(t *testing.T) {
	for _, keepFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("keepFirst=%t", keepFirst), func(t *testing.T) {
			m := &contextModel{}
			cfg := contextSetup(t, m)
			cfg.Window = ports.Window{MaxBytes: 8192}
			if keepFirst {
				cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
					if a.Operation == "excerpt" && a.ToolCallID == "lookup-1" {
						return ports.ErrDenied
					}
					return nil
				}
			}
			n := 0
			cfg.Tools[0].Execute = func(context.Context, json.RawMessage) (string, error) {
				n++
				if n == 1 {
					return strings.Repeat("a", 700), nil
				}
				return strings.Repeat("b", 5000), nil
			}
			m.respond = func(n int, _ ports.ModelRequest) (ports.ModelResponse, error) {
				if n == 1 || n == 3 {
					res := callContext("lookup", "{}")
					res.ToolCalls[0].ID = fmt.Sprintf("lookup-%d", n)
					return res, nil
				}
				return contextDone(), nil
			}
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			input(t, h, "one")
			input(t, h, "two")
			initial := replay(t, rt)
			if len(initial.Messages) != 8 || initial.Context.Version != 0 {
				t.Fatal(len(initial.Messages), initial.Context.Version)
			}
			r, err := h.Inject(t.Context(), "three", ports.InboxEntry{Text: strings.Repeat("z", 3000)})
			t.Logf("keepFirst=%t status=%s err=%v calls=%d", keepFirst, r.Status, err, len(m.requests))
			if err != nil || len(m.requests) != 5 {
				t.Fatal("未能选择足以容纳当前输入的第二组")
			}
			req := m.requests[4]
			wire, _ := json.Marshal(req)
			req.Messages = slices.Clone(req.Messages)
			first, second := len(req.Messages[2].Content), len(req.Messages[6].Content)
			req.Messages[2] = initial.Messages[2]
			one, _ := json.Marshal(req)
			req.Messages[6] = initial.Messages[6]
			original, _ := json.Marshal(req)
			t.Logf("initialBytes=%d sentBytes=%d first=%d second=%d onlySecondBytes=%d max=8192", len(original), len(wire), first, second, len(one))
			if len(one) > 8192 || len(original) <= 8192 {
				t.Fatal("尺寸对照不成立")
			}
			if first != 700 || second >= 5000 {
				t.Error("仅摘录第二组已足够")
			}
		})
	}
}

// 已有正常轮次时，保留原账和合法种子。重启两次再重投失败命令，不能重复接纳。
func TestRejectedContinuation(t *testing.T) {
	ctx := t.Context()
	cfg := withFork(t)
	m := &contextModel{respond: func(int, ports.ModelRequest) (ports.ModelResponse, error) { return contextDone(), nil }}
	cfg.Model, cfg.Offline, cfg.MaxTokens = m, false, 8
	cfg.Window = ports.Window{MaxBytes: 4096, ByteUpperBound: true}
	cfg.TokenBudget = 600
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	input(t, h, "first")
	before := replay(t, rt)
	long := ports.InboxEntry{Text: strings.Repeat("x", 1000)}
	rejected, err := h.Inject(ctx, "long", long)
	if !errors.Is(err, ports.ErrLimit) || rejected.Status != ports.Failed {
		t.Fatal(err, rejected)
	}
	for range 2 {
		if err := rt.Close(ctx); err != nil {
			t.Fatal(err)
		}
		rt = runtimeFor(t, cfg)
		h, err = rt.Resume(ctx, session.TenantID, session.SessionID)
		if err != nil {
			t.Fatal(err)
		}
		v := replay(t, rt)
		again, err := h.Inject(ctx, "long", long)
		if err != nil || again != rejected || !reflect.DeepEqual(v, replay(t, rt)) || !reflect.DeepEqual(v.Messages, before.Messages) || v.ChargedTokens != before.ChargedTokens || len(m.requests) != 1 {
			t.Fatal("unexpected retry", again, err)
		}
	}
	f := submit(t, rt, forkCommand("branch", replay(t, rt).LastSeq))
	seed, err := rt.Replay(ctx, session.TenantID, f.ChildSessionID)
	if err != nil || !reflect.DeepEqual(seed.Messages, before.Messages) || seed.ChargedTokens != 0 {
		t.Fatal(err, seed)
	}
	child, err := rt.Resume(ctx, session.TenantID, f.ChildSessionID)
	if err != nil {
		t.Fatal(err)
	}
	for i, handle := range []api.AgentHandle{h, child} {
		r, err := handle.Inject(ctx, ports.CommandID(fmt.Sprintf("short-%d", i)), ports.InboxEntry{Text: "ok"})
		if err != nil || r.Status != ports.Completed || len(m.requests) != i+2 || len(m.requests[i+1].Messages) != 3 {
			t.Fatal(r, err)
		}
	}
	t.Logf("sends=%d parentCharges=%d seedMessages=%d", len(m.requests), before.ChargedTokens, len(seed.Messages))
}

// 模拟整理预演可通过、最终重建时读数变化，和预演本身就不合格两种情况。
type previewMeter struct {
	*contextModel
	commit bool
	count  int
}

func (m *previewMeter) CountInputTokens(_ context.Context, _ json.RawMessage) (int, error) {
	m.count++
	if m.count <= 2 || m.commit && m.count == 4 {
		return 20, nil
	}
	return 500, nil
}

func TestAdmissionAfterPreview(t *testing.T) {
	for _, name := range []string{"abandoned", "committed"} {
		t.Run(name, func(t *testing.T) {
			m := &previewMeter{contextModel: &contextModel{}, commit: name == "committed"}
			cfg := contextSetup(t, m.contextModel)
			cfg.Model, cfg.MaxTokens, cfg.TokenBudget = m, 8, 200
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			input(t, h, "tool")
			v := replay(t, rt)
			_, err := h.Inject(t.Context(), "over", ports.InboxEntry{Text: "must not appear"})
			got := replay(t, rt)
			if !errors.Is(err, ports.ErrLimit) || len(m.requests) != 2 || got.ChargedTokens != 56 || !reflect.DeepEqual(v.Messages, got.Messages) || len(got.Inbox) != 0 ||
				(got.Context.Version == 1) != m.commit || m.count != 4+int(got.Context.Version) {
				t.Fatal(err, got.Context.Version, m.count, len(got.Messages), got.ChargedTokens)
			}
		})
	}
}

func TestExactAdmission(t *testing.T) {
	for _, name := range []string{"equal", "short"} {
		t.Run(name, func(t *testing.T) {
			m := &meteredModel{contextModel: &contextModel{respond: func(int, ports.ModelRequest) (ports.ModelResponse, error) { return contextDone(), nil }}, tokens: 500}
			cfg := options(t)
			cfg.Offline, cfg.Model, cfg.MaxTokens, cfg.TokenBudget = false, m, 8, 508
			if name == "short" {
				cfg.TokenBudget--
			}
			rt := runtimeFor(t, cfg)
			_, err := create(t, rt).Inject(t.Context(), "ask", ports.InboxEntry{Text: "ok"})
			v := replay(t, rt)
			if name == "short" {
				if !errors.Is(err, ports.ErrLimit) || len(v.Messages) != 0 || len(m.requests) != 0 || v.ChargedTokens != 0 {
					t.Fatal(err, v)
				}
			} else if err != nil || len(m.requests) != 1 || v.ChargedTokens != 508 {
				t.Fatal(err, v)
			}
		})
	}
}
