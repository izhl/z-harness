package agent_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/sessionlog/jsonl"
)

func TestReviewDrainAvailability(t *testing.T) {
	for _, state := range []string{"active", "draining", "reconnected", "external"} {
		t.Run(state, func(t *testing.T) {
			ctx := t.Context()
			tmp := t.TempDir()
			store, err := jsonl.New(filepath.Join(tmp, "data"), filepath.Join(tmp, "keys"))
			if err != nil {
				t.Fatal(err)
			}
			cfg := api.Options{Subject: "owner", TenantID: "t", Log: store, Offline: true}
			if state == "external" {
				cfg.Log = struct{ ports.SessionLog }{store}
			}
			rt, h := open(t, cfg)
			if _, err = h.Inject(ctx, "q", ports.InboxEntry{Text: "sample"}); err != nil {
				t.Fatal(err)
			}
			sub, err := h.Subscribe(ctx, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer sub.Close()
			if state != "active" {
				if err = h.Dispose(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if state == "reconnected" {
				if _, err = rt.Resume(ctx, "t", "s"); err != nil {
					t.Fatal(err)
				}
			}
			ev, err := sub.Next(ctx)
			if ev.Seq != 1 || err != nil {
				t.Fatal(ev.Seq, err)
			}
			path := filepath.Join(tmp, "data", "sessions", "t", "s.jsonl")
			if err = os.Rename(path, path+".held"); err != nil {
				t.Fatal(err)
			}
			_, replayErr := rt.Replay(ctx, "t", "s")
			got, nextErr := sub.Next(ctx)
			if err = os.Rename(path+".held", path); err != nil {
				t.Fatal(err)
			}
			retry, retryErr := sub.Next(ctx)
			t.Logf("unavailable replay=%v next=(%v,blocked=%t) restored next=(%v,blocked=%t)", replayErr, got.Seq, nextErr != nil, retry.Seq, retryErr != nil)
			if replayErr == nil || nextErr == nil || got.Seq != 0 || retryErr == nil && retry.Seq != 2 {
				t.Errorf("unavailable source must block delivery without advancing high-water mark")
			}
		})
	}
}

// 消费者暂停期间发生接管、更换密钥或文件替换。丢页后只能从最后已交付位置继续。
func TestDrainProofInvalidation(t *testing.T) {
	for _, fault := range []string{"key", "replacement", "same-length", "epoch"} {
		t.Run(fault, func(t *testing.T) {
			ctx := t.Context()
			tmp := t.TempDir()
			store, err := jsonl.New(filepath.Join(tmp, "data"), filepath.Join(tmp, "keys"))
			if err != nil {
				t.Fatal(err)
			}
			rt, h := open(t, api.Options{TenantID: "t", Subject: "owner", Log: store, Offline: true})
			if _, err := h.Inject(ctx, "first", ports.InboxEntry{Text: "before"}); err != nil {
				t.Fatal(err)
			}
			sub, err := h.Subscribe(ctx, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer sub.Close()
			if err := h.Dispose(ctx); err != nil {
				t.Fatal(err)
			}
			old := groups(t, store)
			next, err := rt.Resume(ctx, "t", "s")
			if err != nil {
				t.Fatal(err)
			}
			if event, err := sub.Next(ctx); err != nil || event.Seq != 1 {
				t.Fatal(event.Seq, err)
			}
			if _, err := next.Inject(ctx, "new", ports.InboxEntry{Text: "after"}); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(tmp, "data", "sessions", "t", "s.jsonl")
			switch fault {
			case "key":
				path = filepath.Join(tmp, "keys", "t", "s.key")
			case "epoch":
				path = filepath.Join(tmp, "data", "sessions", "t", "s.epoch")
			}
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(path, path+".held"); err != nil {
				t.Fatal(err)
			}
			if fault == "same-length" {
				// 原 inode 原长度，只改一字节。
				if err := os.Rename(path+".held", path); err != nil {
					t.Fatal(err)
				}
			}
			bad := append([]byte(nil), data...)
			if fault != "replacement" {
				bad[0] ^= 1
			}
			if err := os.WriteFile(path, bad, 0600); err != nil {
				t.Fatal(err)
			}
			ev, blocked := sub.Next(ctx)
			if fault == "same-length" {
				if err := os.WriteFile(path, data, 0600); err != nil {
					t.Fatal(err)
				}
			} else if err := os.Rename(path+".held", path); err != nil {
				t.Fatal(err)
			}
			if blocked == nil || ev.Seq != 0 || len(ev.Payload) != 0 {
				t.Fatalf("delivered %d", ev.Seq)
			}
			cancelled, cancel := context.WithCancel(ctx)
			cancel()
			if _, err := sub.Next(cancelled); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			for _, batch := range old {
				for _, want := range batch.Events {
					if want.Seq == 1 {
						continue
					}
					got, err := sub.Next(ctx)
					if err != nil || !reflect.DeepEqual(got, want) {
						t.Fatal(want.Seq, got.Seq, err)
					}
				}
			}
			if got, err := sub.Next(ctx); !errors.Is(err, ports.ErrClosed) || got.Seq != 0 {
				t.Fatal("escaped old writer", got.Seq, err)
			}
		})
	}
}

// 三级会话。父追加只影响本层证明。撤权、删源或换钥都必须使下一帧失败。
func TestDrainAncestors(t *testing.T) {
	ctx := t.Context()
	tmp := t.TempDir()
	store, err := jsonl.New(filepath.Join(tmp, "data"), filepath.Join(tmp, "keys"))
	if err != nil {
		t.Fatal(err)
	}
	var denied ports.SessionID
	var hide bool
	rootLog := filepath.Join(tmp, "data", "sessions", "t", "s.jsonl")
	model := &streamModel{send: func(context.Context, int, func(string) error) (ports.ModelResponse, error) {
		return ports.ModelResponse{FinishReason: "stop", Content: "ok"}, nil
	}}
	cfg := api.Options{TenantID: "t", Subject: "owner", Log: store, Model: model,
		AuthorizeControl: func(context.Context, ports.ControlCommand) error { return nil },
		AuthorizeForkSource: func(_ context.Context, _ ports.TenantID, f ports.ForkOrigin) error {
			if hide && f.SourceSessionID == "s" {
				hide = false
				if err := os.Rename(rootLog, rootLog+".held"); err != nil {
					t.Fatal(err)
				}
			}
			if f.SourceSessionID == denied {
				return ports.ErrDenied
			}
			return nil
		},
	}
	rt, root := open(t, cfg)
	write := func(h api.AgentHandle, id ports.CommandID) {
		t.Helper()
		if _, err := h.Inject(ctx, id, ports.InboxEntry{Text: "persist"}); err != nil {
			t.Fatal(err)
		}
	}
	branch := func(parent ports.SessionID, id ports.CommandID) (ports.SessionID, api.AgentHandle) {
		t.Helper()
		snapshot, err := rt.Replay(ctx, "t", parent)
		if err != nil {
			t.Fatal(err)
		}
		r, err := rt.SubmitControl(ctx, ports.ControlCommand{TenantID: "t", SessionID: parent, ID: id, Kind: ports.Fork, ThroughSeq: snapshot.LastSeq})
		if err != nil {
			t.Fatal(err)
		}
		h, err := rt.Resume(ctx, "t", r.ChildSessionID)
		if err != nil {
			t.Fatal(err)
		}
		return r.ChildSessionID, h
	}
	write(root, "one")
	parent, child := branch("s", "branch")
	write(child, "two")
	_, leaf := branch(parent, "nested")
	write(leaf, "three")
	sub, err := leaf.Subscribe(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	if err := leaf.Dispose(ctx); err != nil {
		t.Fatal(err)
	}
	reads := map[ports.SessionID]int{}
	store.ObserveRead = func(id ports.SessionID, kind string, _ int64, _ ports.EventSeq) {
		if kind == "prefix" {
			reads[id]++
		}
	}
	frame := func(want ports.EventSeq) {
		t.Helper()
		ev, err := sub.Next(ctx)
		if ev.Seq != want || (err == nil) != (want != 0) {
			t.Fatal("sequence", want, ev.Seq, err)
		}
	}
	frame(1)
	frame(2)
	if reads["s"] != 1 || reads[parent] != 1 {
		t.Fatal("prefixes", reads)
	}
	write(root, "after")
	frame(3)
	if reads["s"] != 2 || reads[parent] != 1 {
		t.Fatal("unexpected prefix invalidation", reads)
	}
	denied = "s"
	frame(0)
	denied = ""
	frame(4)
	for i, path := range []string{
		filepath.Join(tmp, "data", "sessions", "t", "s.jsonl"),
		filepath.Join(tmp, "keys", "t", string(parent)+".key"),
	} {
		if err := os.Rename(path, path+".held"); err != nil {
			t.Fatal(err)
		}
		frame(0)
		if err := os.Rename(path+".held", path); err != nil {
			t.Fatal(err)
		}
		frame(ports.EventSeq(5 + i))
	}
	hide = true
	frame(0)
	if err := os.Rename(rootLog+".held", rootLog); err != nil {
		t.Fatal(err)
	}
	frame(7)
}
