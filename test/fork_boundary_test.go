package core_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/izhl/z-harness/api/ports"
)

// 控制与读权回调在不同阶段暂停。源始终是祖父分支，含两个根和一次派生读取。
func TestForkBoundary(t *testing.T) {
	for _, tc := range []struct {
		name                              string
		stage                             int32
		duringRead, redelivery, published bool
	}{
		{"allowed", 2, false, false, true},
		{"denied", 0, false, false, false},
		{"publish", 2, false, false, false},
		{"first_receipt", 3, false, false, true},
		{"redelivery", 2, false, true, true},
		{"during_read", 2, true, false, false},
		{"read_receipt", 3, true, false, true},
		{"read_redelivery", 2, true, true, true},
		{"removed", 2, false, false, false},
		{"cancel_revision", 3, false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			m := &contextModel{respond: func(n int, r ports.ModelRequest) (ports.ModelResponse, error) {
				switch n {
				case 1:
					resp := callContext("lookup", "{}")
					second := resp.ToolCalls[0]
					second.ID = "second"
					resp.ToolCalls = append(resp.ToolCalls, second)
					return resp, nil
				case 2:
					return auditRead(auditRef(r.Messages[2]), 4500, 9), nil
				}
				return contextDone(), nil
			}}
			cfg := contextSetup(t, m)
			cfg.Context = ports.ContextOptions{Tools: true, ExcerptBytes: 128}
			cfg.MaxToolResultBytes = 1024
			var revoked, paused atomic.Bool
			var stage atomic.Int32
			ready, resume := make(chan struct{}), make(chan struct{})
			hold := func(duringRead bool) {
				if tc.stage == 0 || stage.Load() != tc.stage || tc.duringRead != duringRead || paused.Swap(true) {
					return
				}
				close(ready)
				select {
				case <-resume:
				case <-ctx.Done():
				}
			}
			cfg.AuthorizeControl = func(_ context.Context, c ports.ControlCommand) error {
				if c.ID == "cut" {
					stage.Add(1)
					hold(false)
				}
				return nil
			}
			cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
				if a.Operation == "read" && a.ToolCallID == "second" {
					hold(true)
				}
				return nil
			}
			cfg.AuthorizeForkSource = func(_ context.Context, _ ports.TenantID, origin ports.ForkOrigin) error {
				if revoked.Load() && origin.SourceSessionID == session.SessionID {
					return ports.ErrDenied
				}
				return nil
			}
			rt := runtimeFor(t, cfg)
			root := create(t, rt)
			input(t, root, "root")
			seed := replay(t, rt)
			if seed.Messages[5].Content != "测测测" {
				t.Fatal("missing controlled read")
			}
			parent := submit(t, rt, forkCommand("branch", seed.LastSeq)).ChildSessionID
			h, err := rt.Resume(ctx, session.TenantID, parent)
			if err != nil {
				t.Fatal(err)
			}
			input(t, h, "middle")
			v, err := rt.Replay(ctx, session.TenantID, parent)
			if err != nil {
				t.Fatal(err)
			}
			cmd := forkCommand("cut", v.LastSeq)
			cmd.SessionID = parent
			var original ports.CommandReceipt
			if tc.redelivery {
				paused.Store(true)
				original = submit(t, rt, cmd)
				paused.Store(false)
				stage.Store(0)
			}
			if tc.stage == 0 {
				revoked.Store(true)
			}
			path := filepath.Join(cfg.DataDir, "sessions", "demo", "test.jsonl")
			if tc.name == "removed" {
				if err := root.Dispose(ctx); err != nil {
					t.Fatal(err)
				}
			}
			type reply struct {
				receipt ports.CommandReceipt
				err     error
			}
			done := make(chan reply, 1)
			go func() {
				r, err := rt.SubmitControl(ctx, cmd)
				done <- reply{r, err}
			}()
			if tc.stage != 0 {
				select {
				case <-ready:
				case got := <-done:
					t.Fatal("missed authorization boundary", got)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				switch tc.name {
				case "allowed":
					// 父分支更正不改变已授权的历史截点。
					input(t, root, "correction")
				case "cancel_revision":
					cancel()
				case "removed":
					if err := os.Rename(path, path+".offline"); err != nil {
						t.Fatal(err)
					}
				default:
					revoked.Store(true)
				}
				close(resume)
			}
			got := <-done
			if tc.name == "allowed" {
				if got.err != nil || got.receipt.ChildSessionID == "" {
					t.Fatal(got)
				}
				original = got.receipt
			} else if got.err == nil || got.receipt != (ports.CommandReceipt{}) {
				t.Errorf("unexpected receipt %+v", got)
			} else if tc.name != "removed" && tc.name != "cancel_revision" && !errors.Is(got.err, ports.ErrDenied) {
				t.Error(got.err)
			}
			logs, err := filepath.Glob(filepath.Join(filepath.Dir(path), "fork-*.jsonl"))
			if err != nil || len(logs) != 1 && len(logs) != 2 || (len(logs) == 2) != tc.published {
				t.Errorf("published child %v %v", logs, err)
			}
			if tc.name == "removed" {
				if err := os.Rename(path+".offline", path); err != nil {
					t.Fatal(err)
				}
			}
			if err := rt.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
			revoked.Store(false)
			calls := len(m.requests)
			rt = runtimeFor(t, cfg)
			result := submit(t, rt, cmd)
			if original.ID != "" && original != result || submit(t, rt, cmd) != result || len(m.requests) != calls {
				t.Fatal("unstable retry", result)
			}
			child, err := rt.Replay(t.Context(), session.TenantID, result.ChildSessionID)
			if err != nil || child.LastSeq != 2 || child.ChargedTokens != 0 || !reflect.DeepEqual(child.Messages, v.Messages) || child.Fork.Depth != 2 {
				t.Fatal("invalid branch or fees", child.LastSeq, err)
			}
		})
	}
}
