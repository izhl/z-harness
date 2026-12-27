package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/sessionlog/jsonl"
)

// 同租户内的命令键属于整个数据目录。跨会话、跨命令类型及跨进程重投都不能产生第二份效果。
func TestAuditIdentity(t *testing.T) {
	ctx := t.Context()
	cfg := withFork(t)
	cfg.AuthorizeControl = func(context.Context, ports.ControlCommand) error { return nil }
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	input(t, h, "first")
	tail := replay(t, rt).LastSeq
	f := forkCommand("dup", tail)
	receipt := submit(t, rt, f)
	if _, err := h.Inject(ctx, f.ID, ports.InboxEntry{Text: "other"}); !errors.Is(err, ports.ErrCommandConflict) {
		t.Fatal("fork then inject", err)
	}
	if _, err := h.Cancel(ctx, f.ID, ports.CancelOptions{Target: "first"}); !errors.Is(err, ports.ErrCommandConflict) {
		t.Fatal("fork then cancel", err)
	}
	for _, kind := range []ports.ControlKind{ports.Approve, ports.Reject, ports.VerifyOutcome} {
		c := ports.ControlCommand{TenantID: f.TenantID, SessionID: f.SessionID, ID: f.ID, Kind: kind, Reference: "ref"}
		if kind == ports.VerifyOutcome {
			c.Evidence = "confirmed"
		}
		if _, err := rt.SubmitControl(ctx, c); !errors.Is(err, ports.ErrCommandConflict) {
			t.Fatal(kind, err)
		}
	}
	if got := submit(t, rt, f); got != receipt || replay(t, rt).LastSeq != tail {
		t.Fatal("conflicting command changed receipt or parent")
	}
	input(t, h, "later")
	crashCheck(t, rt.Close(ctx))
	rt = runtimeFor(t, cfg)
	if _, err := rt.SubmitControl(ctx, forkCommand("later", tail)); !errors.Is(err, ports.ErrCommandConflict) {
		t.Fatal("inject after cut then fork", err)
	}
	child, err := rt.Resume(ctx, session.TenantID, receipt.ChildSessionID)
	crashCheck(t, err)
	if _, err := child.Inject(ctx, "first", ports.InboxEntry{Text: "原始约束first"}); !errors.Is(err, ports.ErrCommandConflict) {
		t.Fatal("same body, other session", err)
	}
	input(t, child, "other")
	if got := submit(t, rt, f); got != receipt {
		t.Fatal(got)
	}
	crashCheck(t, rt.Close(ctx))
	cfg.TenantID = "other"
	rt = runtimeFor(t, cfg)
	other, err := rt.Create(ctx, ports.CreateOptions{TenantID: cfg.TenantID, SessionID: session.SessionID})
	crashCheck(t, err)
	input(t, other, "dup")
}

func TestConcurrentCommandKey(t *testing.T) {
	ctx := t.Context()
	rt := runtimeFor(t, withFork(t))
	h := create(t, rt)
	input(t, h, "seed")
	f := forkCommand("race", replay(t, rt).LastSeq)
	start := make(chan struct{})
	done := make(chan error, 2)
	go func() { <-start; _, err := rt.SubmitControl(ctx, f); done <- err }()
	go func() { <-start; _, err := h.Inject(ctx, f.ID, ports.InboxEntry{Text: "cmd"}); done <- err }()
	close(start)
	a, b := <-done, <-done
	if a != nil {
		a, b = b, a
	}
	if a != nil || !errors.Is(b, ports.ErrCommandConflict) {
		t.Fatal(a, b)
	}
	input(t, h, "still-open")
}

// 子进程在真实存储内部直接退出，无机会执行 defer。覆盖意图、密钥、代次、首批及目录同步。
func TestAuditCrash(t *testing.T) {
	if stage := os.Getenv("Z_HARNESS_CREATE_STAGE"); stage != "" {
		root := os.Getenv("Z_HARNESS_CREATE_ROOT")
		log, err := jsonl.New(filepath.Join(root, "data"), filepath.Join(root, "keys"))
		crashCheck(t, err)
		log.CreationCheckpoint = func(point string) {
			if point == stage {
				os.Exit(72)
			}
		}
		cfg := withFork(t)
		cfg.Log, cfg.DataDir, cfg.KeyDir = log, "", ""
		rt := runtimeFor(t, cfg)
		submit(t, rt, forkCommand("fork", replay(t, rt).LastSeq))
		t.Fatal("missed creation checkpoint")
	}
	for _, stage := range []string{"before-intent", "intent", "key", "epoch", "initial", "before-publish", "published", "synced"} {
		t.Run(stage, func(t *testing.T) {
			cfg := withFork(t)
			rt := runtimeFor(t, cfg)
			input(t, create(t, rt), "one")
			crashCheck(t, rt.Close(t.Context()))
			parent := replay(t, runtimeFor(t, cfg))
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestAuditCrash$")
			cmd.Env = append(os.Environ(), "Z_HARNESS_CREATE_STAGE="+stage, "Z_HARNESS_CREATE_ROOT="+filepath.Dir(cfg.DataDir))
			output, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 72 {
				t.Fatalf("%v %s", err, output)
			}
			var receipt ports.CommandReceipt
			f := forkCommand("fork", parent.LastSeq)
			for attempt := range 2 {
				rt = runtimeFor(t, cfg)
				r := submit(t, rt, f)
				if r.ChildSessionID == "" || attempt > 0 && r != receipt {
					t.Fatal("unstable receipt", r, receipt)
				}
				receipt = r
				child, err := rt.Replay(t.Context(), session.TenantID, r.ChildSessionID)
				if err != nil || child.LastSeq != 2 || child.Fork == nil || !reflect.DeepEqual(child.Messages, parent.Messages) || !reflect.DeepEqual(replay(t, rt), parent) {
					t.Fatal(err, child)
				}
				crashCheck(t, rt.Close(t.Context()))
			}
			logs, err := filepath.Glob(filepath.Join(cfg.DataDir, "sessions", "demo", "fork-*.jsonl"))
			if err != nil || len(logs) != 1 {
				t.Fatal(logs, err)
			}
		})
	}
}

// 已执行的控制决议也不能被同键 Fork 覆盖，包含一次未明写入的核验。
func TestAuditControlIdentity(t *testing.T) {
	ctx := t.Context()
	cfg, count := approvalConfig(t, "write")
	tool := &cfg.Tools[0]
	tool.Class, tool.Idempotency = ports.NonIdempotent, ports.Manual
	tool.Execute = func(context.Context, json.RawMessage) (string, error) { count.Add(1); return "", errors.New("unknown") }
	rt := runtimeFor(t, cfg)
	a := pause(t, rt)
	if _, err := rt.SubmitControl(ctx, control(a, "allow", "write", ports.Approve)); !errors.Is(err, ports.ErrUnverified) {
		t.Fatal(err)
	}
	v := control(a, "review", "write", ports.VerifyOutcome)
	v.Reference, v.Evidence, v.Conclusion = replay(t, rt).Unverified[0], "receipt", ports.ConfirmedSuccess
	submit(t, rt, v)
	tail := replay(t, rt).LastSeq
	for _, id := range []ports.CommandID{"review", "allow"} {
		if _, err := rt.SubmitControl(ctx, forkCommand(id, tail)); !errors.Is(err, ports.ErrCommandConflict) {
			t.Fatal(id, err)
		}
	}
	if replay(t, rt).LastSeq != tail || count.Load() != 1 {
		t.Fatal("duplicate effect")
	}
	cfg, _ = approvalConfig(t, "write")
	rt = runtimeFor(t, cfg)
	h := create(t, rt)
	if r, err := h.Inject(ctx, "question", ports.InboxEntry{Text: "ask"}); err != nil || r.Status != ports.Paused {
		t.Fatal(r, err)
	}
	if _, err := h.Cancel(ctx, "stop", ports.CancelOptions{Target: "question"}); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.SubmitControl(ctx, forkCommand("stop", replay(t, rt).LastSeq)); !errors.Is(err, ports.ErrCommandConflict) {
		t.Fatal(err)
	}
}

func TestAuditCommandRecovery(t *testing.T) {
	ctx := t.Context()
	cfg := withFork(t)
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	input(t, h, "first")
	f := forkCommand("child", replay(t, rt).LastSeq)
	child := submit(t, rt, f).ChildSessionID
	input(t, h, "later")
	crashCheck(t, rt.Close(ctx))
	path := filepath.Join(cfg.DataDir, "sessions", "demo", ".commands")
	// 模拟升级前只有已提交日志。重建后子会话的分叉键与父会话后续命令均可追溯。
	crashCheck(t, os.Remove(path))
	rt = runtimeFor(t, cfg)
	if _, err := rt.SubmitControl(ctx, forkCommand("later", f.ThroughSeq)); !errors.Is(err, ports.ErrCommandConflict) {
		t.Fatal(err)
	}
	h, err := rt.Resume(ctx, session.TenantID, session.SessionID)
	crashCheck(t, err)
	if _, err := h.Inject(ctx, "child", ports.InboxEntry{Text: "other"}); !errors.Is(err, ports.ErrCommandConflict) {
		t.Fatal(err)
	}
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("conflict checks must leave the legacy command index absent", err)
	}
	// 首次真正占用时补齐历史索引，再验证损坏处理。
	input(t, h, "rebuild")
	crashCheck(t, rt.Close(ctx))
	data, err := os.ReadFile(path)
	crashCheck(t, err)
	// 完整记录被截掉，尾部短写，以及同长修改均不能放行。
	changed := append([]byte(nil), data...)
	changed[0] ^= 1
	for _, invalid := range [][]byte{changed, data[:len(data)-64], data[:len(data)-1]} {
		crashCheck(t, os.WriteFile(path, invalid, 0600))
		rt = runtimeFor(t, cfg)
		if _, err := rt.SubmitControl(ctx, f); !errors.Is(err, ports.ErrCorrupt) {
			t.Fatal(err)
		}
		replay(t, rt)
		crashCheck(t, rt.Close(ctx))
	}
	// 已有可验证占用时，无关会话丢失密钥不能阻止正常会话接收新输入。
	crashCheck(t, os.WriteFile(path, data, 0600))
	crashCheck(t, os.Remove(filepath.Join(cfg.KeyDir, "demo", string(child)+".key")))
	rt = runtimeFor(t, cfg)
	h, err = rt.Resume(ctx, session.TenantID, session.SessionID)
	crashCheck(t, err)
	if _, err := h.Inject(ctx, "child", ports.InboxEntry{Text: "other"}); !errors.Is(err, ports.ErrCommandConflict) {
		t.Fatal("rebuilt index lost the fork command", err)
	}
	input(t, h, "healthy")
}
