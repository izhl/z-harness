package core_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

// 一份摘要覆盖两个独立的普通结果。只撤销第二个来源，父会话已补偿，子会话保留摘要。
func TestContextDeliveryBranches(t *testing.T) {
	ctx := t.Context()
	m := &contextModel{respond: func(n int, _ ports.ModelRequest) (ports.ModelResponse, error) {
		if n != 1 {
			return contextDone(), nil
		}
		result := callContext("lookup", "{}")
		second := result.ToolCalls[0]
		second.ID = "second-result"
		result.ToolCalls = append(result.ToolCalls, second)
		return result, nil
	}}
	cfg := contextSetup(t, m)
	cfg.Profile = "domain"
	var revoked atomic.Bool
	var countdown atomic.Int32
	cfg.AuthorizeControl = func(context.Context, ports.ControlCommand) error {
		if countdown.Load() > 0 && countdown.Add(-1) == 0 {
			revoked.Store(true)
		}
		return nil
	}
	var first, second atomic.Uint64
	cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
		if a.Operation != "read" {
			return nil
		}
		seq := &first
		if a.ToolCallID == "second-result" {
			seq = &second
		} else if a.ToolCallID != "reused" {
			t.Error("unexpected call", a)
		}
		seq.CompareAndSwap(0, uint64(a.SourceSeq))
		if a.TenantID != session.TenantID || a.SourceSessionID != session.SessionID || a.Profile != "domain" || a.Subject != cfg.Subject ||
			a.SourceSeq == 0 || uint64(a.SourceSeq) != seq.Load() || a.Offset != 0 || a.Limit != 6000 || len(a.Reference) != 64 {
			t.Error("lost root", a)
		}
		if revoked.Load() && seq == &second {
			return ports.ErrDenied
		}
		return nil
	}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	input(t, h, "pair")
	edit := h.(api.ContextEditor).EditContext
	initial := replay(t, rt)
	seq, err := edit(ctx, ports.ContextEdit{ExpectedSeq: initial.LastSeq, Reference: initial.Context.References[2], Summary: deliverySummary})
	if err != nil || first.Load() == 0 || second.Load() <= first.Load() {
		t.Fatal("incomplete roots", err, first.Load(), second.Load())
	}
	branch := forkCommand("child", seq)
	receipt := submit(t, rt, branch)
	id := receipt.ChildSessionID
	active, err := rt.Replay(ctx, session.TenantID, id)
	if err != nil || active.Context.Version != 1 || !strings.HasPrefix(active.Context.Messages[2].Content, deliverySummary) ||
		active.Context.References[2] == replay(t, rt).Context.References[2] {
		t.Fatal("invalid child", err)
	}
	_, err = edit(ctx, ports.ContextEdit{ExpectedSeq: seq, BaseVersion: 1, RevertsSeq: seq})
	if err != nil {
		t.Fatal(err)
	}
	restored := replay(t, rt)
	if restored.Context.Version != 2 || restored.Context.Messages[2].Content != initial.Messages[2].Content {
		t.Fatal("missing compensation")
	}
	if err = rt.Close(ctx); err != nil {
		t.Fatal(err)
	}
	rt = runtimeFor(t, cfg)
	child, err := rt.Resume(ctx, session.TenantID, id)
	if err != nil {
		t.Fatal(err)
	}
	// 重投分叉命令时，在返回历史回执前的控制回调中撤权。
	countdown.Store(2)
	if r, err := rt.SubmitControl(ctx, branch); !errors.Is(err, ports.ErrDenied) || r != (ports.CommandReceipt{}) {
		t.Fatal("revoked while authorizing receipt", err)
	}
	for _, sid := range []ports.SessionID{session.SessionID, id} {
		if v, err := rt.Replay(ctx, session.TenantID, sid); !errors.Is(err, ports.ErrDenied) || len(v.Messages) != 0 {
			t.Fatal("replay", sid, err)
		}
	}
	if r, err := child.Inject(ctx, "continue", ports.InboxEntry{Text: "new"}); !errors.Is(err, ports.ErrDenied) || r.ID != "" || len(m.requests) != 2 {
		t.Fatal("child dispatch", err)
	}
	for _, c := range []ports.ControlCommand{branch, forkCommand("after-revert", restored.LastSeq)} {
		if r, err := rt.SubmitControl(ctx, c); !errors.Is(err, ports.ErrDenied) || r != (ports.CommandReceipt{}) {
			t.Fatal("fork receipt", err)
		}
	}
	revoked.Store(false)
	if submit(t, rt, branch) != receipt {
		t.Fatal("changed fork receipt")
	}
	input(t, child, "continue")
	if len(m.requests) != 3 || m.requests[2].Messages[2].Content != active.Context.Messages[2].Content {
		t.Fatal("lost child summary")
	}
	h, err = rt.Resume(ctx, session.TenantID, session.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	input(t, h, "after")
	if len(m.requests) != 4 || m.requests[3].Messages[2].Content != initial.Messages[2].Content {
		t.Fatal("lost parent compensation")
	}
}

func TestContextDeliveryReadDenied(t *testing.T) {
	for _, mode := range []string{"summary", "excerpt", "after-commit", "unguarded"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			m := &contextModel{}
			cfg := contextSetup(t, m)
			var revoked atomic.Bool
			revoked.Store(mode != "after-commit")
			cfg.Observer = contextObserver(func(o ports.Observation) {
				if o.Type == "context/compaction-applied" {
					revoked.Store(true)
				}
			})
			cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
				if a.Operation == "read" && revoked.Load() {
					return ports.ErrDenied
				}
				return nil
			}
			if mode != "summary" {
				cfg.Context.ExcerptBytes = 128
			}
			if mode == "unguarded" {
				cfg.AuthorizeContext = nil
			}
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			input(t, h, "one")
			if mode == "unguarded" {
				input(t, h, "two")
				if err := rt.Close(ctx); err != nil {
					t.Fatal(err)
				}
				rt = runtimeFor(t, cfg)
				h, err := rt.Resume(ctx, session.TenantID, session.SessionID)
				if err != nil {
					t.Fatal(err)
				}
				input(t, h, "three")
				if v := replay(t, rt); v.Context.Version != 1 || len(m.requests) != 4 {
					t.Fatal("unguarded excerpt")
				}
				return
			}
			v := replay(t, rt)
			var err error
			if mode == "summary" {
				_, err = h.(api.ContextEditor).EditContext(ctx, ports.ContextEdit{ExpectedSeq: v.LastSeq, Reference: v.Context.References[2], Summary: deliverySummary})
			} else {
				_, err = h.Inject(ctx, "two", ports.InboxEntry{Text: "two"})
			}
			if !errors.Is(err, ports.ErrDenied) || len(m.requests) != 2 {
				t.Fatal("action authorized an unreadable source", err, len(m.requests))
			}
			revoked.Store(false)
			var version uint64
			if mode == "after-commit" {
				version = 1
			}
			if got := replay(t, rt); got.Context.Version != version || got.ChargedTokens != v.ChargedTokens || len(got.Messages) != len(v.Messages) {
				t.Fatal("wrong committed view or charge", got.Context.Version, got.ChargedTokens)
			}
		})
	}
}

func TestContextDeliveryFailover(t *testing.T) {
	var revoked atomic.Bool
	m, fallback := &contextModel{}, &contextModel{}
	cfg := contextSetup(t, m)
	cfg.Context.ExcerptBytes = 128
	cfg.Failover = fallback
	cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
		if a.Operation == "read" && revoked.Load() {
			return ports.ErrDenied
		}
		return nil
	}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	input(t, h, "one")
	before := replay(t, rt)
	m.respond = func(_ int, r ports.ModelRequest) (ports.ModelResponse, error) {
		if !strings.Contains(r.Messages[2].Content, "[ref:") {
			t.Error("missing excerpt")
		}
		revoked.Store(true)
		return ports.ModelResponse{}, ports.ErrModelTransport
	}
	r, err := h.Inject(t.Context(), "two", ports.InboxEntry{Text: "two"})
	if !errors.Is(err, ports.ErrDenied) || r != (ports.CommandReceipt{}) || len(m.requests) != 3 || len(fallback.requests) != 0 {
		t.Fatal("fallback", err)
	}
	revoked.Store(false)
	if v := replay(t, rt); v.Status != ports.Failed || v.ChargedTokens <= before.ChargedTokens || v.Context.Version != 1 {
		t.Fatal("lost settlement", v.Status, v.ChargedTokens)
	}
}

// 分叉截点及已释放写者的尾部都可以早于后来的摘要。旧投影仍须逐次核验即将交付的根结果。
func TestContextHistoricalFork(t *testing.T) {
	ctx := t.Context()
	m := &contextModel{}
	cfg := contextSetup(t, m)
	cfg.AuthorizeControl = withFork(t).AuthorizeControl
	var revoked atomic.Bool
	cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
		if a.Operation == "read" && revoked.Load() && a.SourceSessionID == session.SessionID && a.ToolCallID == "reused" && a.Offset == 0 && a.Limit == 6000 {
			return ports.ErrDenied
		}
		return nil
	}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	input(t, h, "first")
	before := replay(t, rt)
	branch := forkCommand("raw", before.LastSeq)
	receipt := submit(t, rt, branch)
	id := receipt.ChildSessionID
	sub, err := h.Subscribe(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	if _, err = sub.Next(ctx); err != nil {
		t.Fatal(err)
	}
	if err = h.Dispose(ctx); err != nil {
		t.Fatal(err)
	}
	h, err = rt.Resume(ctx, session.TenantID, session.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	current := replay(t, rt)
	_, err = h.(api.ContextEditor).EditContext(ctx, ports.ContextEdit{ExpectedSeq: current.LastSeq, Reference: current.Context.References[2], Summary: deliverySummary})
	if err != nil {
		t.Fatal(err)
	}
	revoked.Store(true)
	if e, err := sub.Next(ctx); !errors.Is(err, ports.ErrDenied) || len(e.Payload) != 0 {
		t.Error("draining raw history", err)
	}
	for _, c := range []ports.ControlCommand{branch, forkCommand("another", before.LastSeq)} {
		if r, err := rt.SubmitControl(ctx, c); !errors.Is(err, ports.ErrDenied) || r != (ports.CommandReceipt{}) {
			t.Error("historical fork", err)
		}
	}
	if v, err := rt.Replay(ctx, session.TenantID, id); !errors.Is(err, ports.ErrDenied) || len(v.Messages) != 0 {
		t.Error("raw replay", err)
	}
	if child, err := rt.Resume(ctx, session.TenantID, id); !errors.Is(err, ports.ErrDenied) || child != nil {
		t.Error("raw resume", err)
	}
	revoked.Store(false)
	if e, err := sub.Next(ctx); err != nil || e.Seq != 2 {
		t.Fatal("drain cursor", err, e.Seq)
	}
	if v, err := rt.Replay(ctx, session.TenantID, id); err != nil || v.Context.Version != 0 || v.Messages[2].Content != before.Messages[2].Content || len(m.requests) != 2 {
		t.Fatal("changed seed", err)
	}
	if err = rt.Close(ctx); err != nil {
		t.Fatal(err)
	}
	cfg.AuthorizeContext = nil
	if _, err := runtimeFor(t, cfg).Replay(ctx, session.TenantID, id); !errors.Is(err, ports.ErrDenied) {
		t.Fatal("missing callback", err)
	}

	cfg = contextSetup(t, &contextModel{})
	cfg.AuthorizeContext = nil
	cfg.AuthorizeControl = withFork(t).AuthorizeControl
	rt = runtimeFor(t, cfg)
	input(t, create(t, rt), "plain")
	raw := replay(t, rt)
	plain := submit(t, rt, forkCommand("plain-copy", raw.LastSeq))
	if v, err := rt.Replay(ctx, session.TenantID, plain.ChildSessionID); err != nil || v.Messages[2].Content != raw.Messages[2].Content {
		t.Fatal("plain fork", err)
	}
}
