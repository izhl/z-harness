package core_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/sessionlog/jsonl"
)

// 在第二个根授权时收回第一个根的读权。禁止先发布再用错误回执掩盖。
func TestForkRootChange(t *testing.T) {
	m := &contextModel{respond: func(step int, _ ports.ModelRequest) (ports.ModelResponse, error) {
		if step == 1 || step == 3 {
			r := callContext("lookup", "{}")
			if step == 3 {
				r.ToolCalls[0].ID = "other"
			}
			return r, nil
		}
		return contextDone(), nil
	}}
	cfg := contextSetup(t, m)
	var controls atomic.Int32
	var changed atomic.Bool
	cfg.AuthorizeControl = func(context.Context, ports.ControlCommand) error { controls.Add(1); return nil }
	cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
		if a.Operation == "read" && controls.Load() == 2 {
			if a.ToolCallID == "other" {
				changed.Store(true)
			} else if changed.Load() {
				return ports.ErrDenied
			}
		}
		return nil
	}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	input(t, h, "one")
	input(t, h, "two")
	cmd := forkCommand("cut", replay(t, rt).LastSeq)
	got, err := rt.SubmitControl(t.Context(), cmd)
	if !changed.Load() || !errors.Is(err, ports.ErrDenied) || got != (ports.CommandReceipt{}) {
		t.Error(got, err)
	}
	logs, err := filepath.Glob(filepath.Join(cfg.DataDir, "sessions", "demo", "fork-*.jsonl"))
	if err != nil || len(logs) != 0 {
		t.Fatal(logs, err)
	}
}

// 逐帧检查根范围时撤回祖先权限，当前帧和回放都不能再使用此前获得的许可。
func TestForkRevokeDuringRead(t *testing.T) {
	ctx := t.Context()
	m := &contextModel{}
	cfg := contextSetup(t, m)
	cfg.AuthorizeControl = withFork(t).AuthorizeControl
	var revoke, denied, offline atomic.Bool
	path := filepath.Join(cfg.DataDir, "sessions", "demo", "test.jsonl")
	cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
		if a.Operation == "read" && revoke.Swap(false) {
			denied.Store(true)
		}
		if a.Operation == "read" && offline.Swap(false) {
			if err := os.Rename(path, path+".offline"); err != nil {
				t.Error(err)
			}
		}
		return nil
	}
	cfg.AuthorizeForkSource = func(context.Context, ports.TenantID, ports.ForkOrigin) error {
		if denied.Load() {
			return ports.ErrDenied
		}
		return nil
	}
	rt := runtimeFor(t, cfg)
	root := create(t, rt)
	input(t, root, "seed")
	id := submit(t, rt, forkCommand("cut", replay(t, rt).LastSeq)).ChildSessionID
	h, err := rt.Resume(ctx, session.TenantID, id)
	if err != nil {
		t.Fatal(err)
	}
	sub, err := h.Subscribe(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	revoke.Store(true)
	if v, err := rt.Replay(ctx, session.TenantID, id); !errors.Is(err, ports.ErrDenied) || len(v.Messages) > 0 {
		t.Error("stale replay", err)
	}
	denied.Store(false)
	revoke.Store(true)
	if got, err := h.Inject(ctx, "next", ports.InboxEntry{Text: "later"}); !errors.Is(err, ports.ErrDenied) || got.ID != "" || len(m.requests) != 2 {
		t.Error("stale dispatch", got, err)
	}
	denied.Store(false)
	for i := 1; i <= 2; i++ {
		if i == 2 {
			if err := h.Dispose(ctx); err != nil {
				t.Fatal(err)
			}
		}
		revoke.Store(true)
		if e, err := sub.Next(ctx); !errors.Is(err, ports.ErrDenied) || e.Seq != 0 || len(e.Payload) > 0 {
			t.Error("stale frame", e.Seq, err)
		}
		denied.Store(false)
		if e, err := sub.Next(ctx); err != nil || int(e.Seq) != i {
			t.Fatal("cursor moved", i, e.Seq, err)
		}
	}
	if err := root.Dispose(ctx); err != nil {
		t.Fatal(err)
	}
	offline.Store(true)
	if v, err := rt.Replay(ctx, session.TenantID, id); err == nil || len(v.Messages) != 0 {
		t.Error("offline ancestor", err)
	}
	if err := os.Rename(path+".offline", path); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.Replay(ctx, session.TenantID, id); err != nil {
		t.Fatal(err)
	}
}

type delayedForkLog struct {
	ports.SessionLog
	created, failRead int
}

func (l *delayedForkLog) Create(ctx context.Context, h ports.SessionHeader) (ports.WriteHandle, error) {
	l.created++
	return l.SessionLog.Create(ctx, h)
}

func (l *delayedForkLog) OpenRead(ctx context.Context, t ports.TenantID, id ports.SessionID) (ports.Reader, error) {
	if l.failRead > 0 {
		l.failRead--
		if l.failRead == 0 {
			return nil, ports.ErrNotFound
		}
	}
	return l.SessionLog.OpenRead(ctx, t, id)
}

// 已见子批次后，回执复核期间暂不可读不能退回首次创建。
func TestForkReceiptUnavailable(t *testing.T) {
	cfg := withFork(t)
	store, err := jsonl.New(cfg.DataDir, cfg.KeyDir)
	if err != nil {
		t.Fatal(err)
	}
	log := &delayedForkLog{SessionLog: store}
	cfg.Log, cfg.DataDir, cfg.KeyDir = log, "", ""
	rt := runtimeFor(t, cfg)
	input(t, create(t, rt), "one")
	cmd := forkCommand("branch", replay(t, rt).LastSeq)
	first := submit(t, rt, cmd)
	// 首读子批次成功后，依次模拟父来源、重开子日志及交付前的读取失败。
	for _, at := range []int{2, 3, 4} {
		log.failRead = at
		got, err := rt.SubmitControl(t.Context(), cmd)
		if !errors.Is(err, ports.ErrNotFound) || got != (ports.CommandReceipt{}) || log.created != 2 {
			t.Fatal("repeated create or stale receipt", at, got, err, log.created)
		}
		if submit(t, rt, cmd) != first || log.created != 2 {
			t.Fatal("changed child")
		}
	}
}

// 宿主把同次控制请求的授权代和失效信号一起传入。最后的祖先回调仍返回允许，
// 但同时撤销先前授予的控制权或根读权。即使之后不再调用该项检查也必须拒绝。
func TestForkRevision(t *testing.T) {
	type revisionKey struct{}
	for _, tc := range []struct {
		name      string
		stage     int
		revoke    string
		published bool
	}{
		{"stable", 0, "", true},
		{"publish", 2, "control", false},
		{"first_receipt", 3, "read", true},
		{"redelivery", 2, "control", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := contextSetup(t, &contextModel{})
			revision := 1
			scope := func() (context.Context, context.CancelFunc) {
				return context.WithCancel(context.WithValue(t.Context(), revisionKey{}, revision))
			}
			ctx, revoke := scope()
			defer revoke()
			controls, reads, sources := 0, 0, 0
			denied := ""
			cfg.AuthorizeControl = func(c context.Context, _ ports.ControlCommand) error {
				if denied == "control" || c.Value(revisionKey{}) != revision {
					return ports.ErrDenied
				}
				controls++
				return nil
			}
			cfg.AuthorizeContext = func(c context.Context, a ports.ContextAccess) error {
				if a.Operation == "read" && c.Value(revisionKey{}) != nil {
					if denied == "read" || c.Value(revisionKey{}) != revision {
						return ports.ErrDenied
					}
					reads++
				}
				return nil
			}
			armed := false
			cfg.AuthorizeForkSource = func(c context.Context, _ ports.TenantID, _ ports.ForkOrigin) error {
				if c.Value(revisionKey{}) != revision {
					return ports.ErrDenied
				}
				sources++
				if armed && controls == tc.stage {
					denied = tc.revoke
					revision++
					revoke()
				}
				return nil
			}
			rt := runtimeFor(t, cfg)
			input(t, create(t, rt), "seed")
			cmd := forkCommand("versioned", replay(t, rt).LastSeq)
			var prior ports.CommandReceipt
			if tc.name == "redelivery" {
				var err error
				prior, err = rt.SubmitControl(ctx, cmd)
				if err != nil {
					t.Fatal(err)
				}
				controls, reads, sources = 0, 0, 0
			}
			armed = true
			got, err := rt.SubmitControl(ctx, cmd)
			if controls < 2 || reads < 2 || sources < 2 {
				t.Fatal("incomplete policy scope", controls, reads, sources)
			}
			if tc.revoke == "" {
				if err != nil || got.ChildSessionID == "" {
					t.Fatal(got, err)
				}
				prior = got
			} else if err == nil || got != (ports.CommandReceipt{}) || denied != tc.revoke || ctx.Err() == nil {
				t.Fatal("accepted stale policy revision", got, err)
			}
			logs, err := filepath.Glob(filepath.Join(cfg.DataDir, "sessions", "demo", "fork-*.jsonl"))
			if err != nil || (len(logs) == 1) != tc.published || len(logs) > 1 {
				t.Fatal("wrong publication state", logs, err)
			}
			armed, denied = false, ""
			revision++
			fresh, stop := scope()
			defer stop()
			retry, err := rt.SubmitControl(fresh, cmd)
			if err != nil || retry.ChildSessionID == "" || prior.ID != "" && retry != prior {
				t.Fatal("wrong retry", retry, err)
			}
		})
	}
}
