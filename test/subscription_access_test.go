package core_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

// 旧页已形成后新增第二个摘录，旧来源集合不得跨过新提交。
// 授权回调本身也可写入；拒绝或关闭后不能交付暂存的下一帧。
func TestPageSourceRefresh(t *testing.T) {
	for _, kind := range []string{"between", "callback", "reentrant", "drain", "close"} {
		t.Run(kind, func(t *testing.T) {
			ctx := t.Context()
			m := &contextModel{respond: func(i int, _ ports.ModelRequest) (ports.ModelResponse, error) {
				if i == 1 || i == 3 || kind == "reentrant" && i == 5 {
					r := callContext("lookup", "{}")
					r.ToolCalls[0].ID = fmt.Sprint("root-", i)
					return r, nil
				}
				return contextDone(), nil
			}}
			cfg := contextSetup(t, m)
			cfg.Context.ExcerptBytes = 128
			var revoked, armed, second atomic.Bool
			blocked := "root-3"
			if kind == "reentrant" {
				blocked = "root-5"
			}
			var h api.AgentHandle
			var sub ports.Subscription
			cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
				if a.Operation != "read" {
					return nil
				}
				if armed.Swap(false) {
					if kind == "close" {
						return sub.Close()
					}
					if kind == "reentrant" && second.Load() {
						input(t, h, "four")
					} else {
						input(t, h, "three")
						if kind == "reentrant" {
							second.Store(true)
							armed.Store(true)
							return nil
						}
					}
					revoked.Store(true)
				}
				if a.ToolCallID == blocked && revoked.Load() {
					return ports.ErrDenied
				}
				return nil
			}
			rt := runtimeFor(t, cfg)
			h = create(t, rt)
			input(t, h, "one")
			input(t, h, "two")
			var err error
			sub, err = h.Subscribe(ctx, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer sub.Close()
			deliver := func(want ports.EventSeq) {
				t.Helper()
				if ev, e := sub.Next(ctx); e != nil || ev.Seq != want {
					t.Fatal("游标不符", ev.Seq, want, e)
				}
			}
			deny := func(want error) {
				t.Helper()
				if ev, e := sub.Next(ctx); !errors.Is(e, want) || ev.Seq != 0 || len(ev.Payload) != 0 {
					t.Fatal("交付了失效的帧", ev.Seq, e)
				}
			}
			deliver(1)
			switch kind {
			case "close":
				armed.Store(true)
				deny(ports.ErrClosed)
				return
			case "callback":
				armed.Store(true)
			case "reentrant":
				// 完整重放中的授权再次写入。新来源在初次重放的批尾之后。
				armed.Store(true)
				deny(ports.ErrSeqConflict)
			case "between":
				input(t, h, "three")
				revoked.Store(true)
			case "drain":
				if err = h.Dispose(ctx); err != nil {
					t.Fatal(err)
				}
				if _, err = rt.Resume(ctx, session.TenantID, session.SessionID); err != nil {
					t.Fatal(err)
				}
				// 第二个未摘录的工具结果也属于旧写者的历史前缀。
				revoked.Store(true)
			}
			deny(ports.ErrDenied)
			revoked.Store(false)
			deliver(2)
			revoked.Store(true)
			deny(ports.ErrDenied)
			revoked.Store(false)
			deliver(3)
		})
	}
}

// 第一个分支写者的订阅跨两次接管排空，逐帧复核根结果，只看到自己的释放事件。
func TestBranchSubscriptionHandoffs(t *testing.T) {
	ctx := t.Context()
	cfg := contextSetup(t, &contextModel{})
	cfg.AuthorizeControl = withFork(t).AuthorizeControl
	cfg.Context.ExcerptBytes = 128
	var revoked atomic.Bool
	var reads atomic.Int64
	cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
		if a.Operation == "read" && a.SourceSessionID == session.SessionID && a.ToolCallID == "reused" && a.Limit == 6000 {
			reads.Add(1)
			if revoked.Load() {
				return ports.ErrDenied
			}
		}
		return nil
	}
	rt := runtimeFor(t, cfg)
	input(t, create(t, rt), "root")
	id := submit(t, rt, forkCommand("branch", replay(t, rt).LastSeq)).ChildSessionID
	resume := func() api.AgentHandle {
		t.Helper()
		h, err := rt.Resume(ctx, session.TenantID, id)
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	child := resume()
	input(t, child, "first")
	sub, err := child.Subscribe(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	var after ports.EventSeq
	deliver := func() string {
		t.Helper()
		before := reads.Load()
		ev, err := sub.Next(ctx)
		if err != nil || reads.Load() <= before || ev.Seq != after+1 || ev.SessionID != id {
			t.Fatal("missing source check or wrong sequence", ev.Seq, after, err)
		}
		after = ev.Seq
		return ev.Type
	}
	deliver()
	if err = child.Dispose(ctx); err != nil {
		t.Fatal(err)
	}
	closed, err := rt.Replay(ctx, session.TenantID, id)
	if err != nil || closed.Context.Version != 1 {
		t.Fatal("missing excerpt", err)
	}
	for _, command := range []string{"second", "third"} {
		child = resume()
		input(t, child, command)
		deliver()
		revoked.Store(true)
		before := reads.Load()
		if ev, err := sub.Next(ctx); !errors.Is(err, ports.ErrDenied) || ev.Seq != 0 || len(ev.Payload) != 0 || reads.Load() <= before {
			t.Fatal("delivery after revocation", ev.Seq, err)
		}
		revoked.Store(false)
		deliver()
		if err = child.Dispose(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for after < closed.LastSeq {
		if released := deliver() == "session/lease-released"; released != (after == closed.LastSeq) {
			t.Fatal("wrong release boundary", after)
		}
	}
	if ev, err := sub.Next(ctx); !errors.Is(err, ports.ErrClosed) || ev.Seq != 0 {
		t.Fatal("crossed original writer boundary", ev.Seq, err)
	}
}
