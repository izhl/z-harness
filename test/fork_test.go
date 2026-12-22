package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/sessionlog/jsonl"
)

func forkCommand(id ports.CommandID, through ports.EventSeq) ports.ControlCommand {
	return ports.ControlCommand{TenantID: session.TenantID, SessionID: session.SessionID, Kind: ports.Fork, ID: id, ThroughSeq: through}
}

func withFork(t *testing.T) api.Options {
	cfg := options(t)
	cfg.AuthorizeControl = func(_ context.Context, c ports.ControlCommand) error {
		if c.Kind != ports.Fork {
			return ports.ErrDenied
		}
		return nil
	}
	return cfg
}

// 父会话继续写入后，仍按指定批尾冻结独立的历史种子。
func TestFork(t *testing.T) {
	ctx := t.Context()
	cfg := withFork(t)
	cfg.SystemPrompt = "rules"
	rt := runtimeFor(t, cfg)
	parent := create(t, rt)
	if _, err := parent.Inject(ctx, "first", ports.InboxEntry{Text: "first"}); err != nil {
		t.Fatal(err)
	}
	seed := replay(t, rt)
	if _, err := parent.Inject(ctx, "second", ports.InboxEntry{Text: "second"}); err != nil {
		t.Fatal(err)
	}
	current := replay(t, rt)
	command := forkCommand("branch", seed.LastSeq)
	receipt := submit(t, rt, command)
	id := receipt.ChildSessionID
	v, err := rt.Replay(ctx, session.TenantID, id)
	if err != nil || id == session.SessionID || v.Fork == nil || v.Fork.ThroughSeq != seed.LastSeq ||
		v.Fork.SourceSessionID != session.SessionID || v.Fork.SeedLength != len(seed.Messages) || v.Fork.SeedHash == "" ||
		v.Fork.ProjectionVersion != seed.Context.Version ||
		!reflect.DeepEqual(v.Messages, seed.Messages) || v.ChargedTokens != 0 || len(v.Inbox) != 0 || v.Status != ports.Ready {
		t.Fatalf("invalid child: %+v %v", v, err)
	}
	h, err := rt.Resume(ctx, session.TenantID, id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = h.Inject(ctx, "third", ports.InboxEntry{Text: "child"}); err != nil {
		t.Fatal(err)
	}
	if submit(t, rt, command) != receipt || !reflect.DeepEqual(replay(t, rt), current) {
		t.Fatal("fork changed parent or receipt")
	}
	child, err := rt.Replay(ctx, session.TenantID, id)
	if err != nil || len(child.Messages) != len(seed.Messages)+2 {
		t.Fatal(child, err)
	}
	command.SessionID, command.ThroughSeq, command.ID = id, child.LastSeq, "nested"
	grandchild := submit(t, rt, command)
	again, err := rt.Replay(ctx, session.TenantID, grandchild.ChildSessionID)
	if err != nil || !reflect.DeepEqual(again.Messages, child.Messages) {
		t.Fatal(again, err)
	}
}

func TestForkBoundaries(t *testing.T) {
	ctx := t.Context()
	cfg := withFork(t)
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	begin := replay(t, rt)
	if _, err := h.Inject(ctx, "first", ports.InboxEntry{Text: "text"}); err != nil {
		t.Fatal(err)
	}
	tail := replay(t, rt).LastSeq
	for _, bad := range []ports.EventSeq{0, begin.LastSeq, begin.LastSeq + 1, tail - 1, tail + 1} {
		if _, err := rt.SubmitControl(ctx, forkCommand("bad", bad)); err == nil {
			t.Fatalf("accepted %d", bad)
		}
	}
	req := forkCommand("branch", tail)
	submit(t, rt, req)
	req.ThroughSeq = begin.LastSeq
	if _, err := rt.SubmitControl(ctx, req); !errors.Is(err, ports.ErrCommandConflict) {
		t.Fatal(err)
	}
	if err := rt.Close(ctx); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		change func(*api.Options)
		want   error
	}{
		{"no permission", func(o *api.Options) { o.AuthorizeControl = nil }, ports.ErrDenied},
		{"wrong owner", func(o *api.Options) { o.Subject = "other" }, ports.ErrDenied},
		{"domain change", func(o *api.Options) { o.Profile = "other" }, ports.ErrBinding},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := cfg
			tc.change(&o)
			if _, err := runtimeFor(t, o).SubmitControl(ctx, forkCommand("other", tail)); !errors.Is(err, tc.want) {
				t.Fatal(err)
			}
		})
	}
}

// 重启后重交同一控制命令，从新分支首批返回相同回执；撤权与缺钥均不得泄露种子。
func TestForkRecovery(t *testing.T) {
	ctx := t.Context()
	cfg := withFork(t)
	var revoked atomic.Bool
	cfg.AuthorizeForkSource = func(context.Context, ports.TenantID, ports.ForkOrigin) error {
		if revoked.Load() {
			return ports.ErrDenied
		}
		return nil
	}
	rt := runtimeFor(t, cfg)
	if _, err := create(t, rt).Inject(ctx, "first", ports.InboxEntry{Text: "text"}); err != nil {
		t.Fatal(err)
	}
	req := forkCommand("retry", replay(t, rt).LastSeq)
	receipt := submit(t, rt, req)
	for range 2 {
		if err := rt.Close(ctx); err != nil {
			t.Fatal(err)
		}
		rt = runtimeFor(t, cfg)
		if submit(t, rt, req) != receipt {
			t.Fatal("unstable receipt")
		}
	}
	id := receipt.ChildSessionID
	plain := cfg
	plain.AuthorizeForkSource = nil
	if _, err := runtimeFor(t, plain).Replay(ctx, session.TenantID, id); !errors.Is(err, ports.ErrDenied) {
		t.Fatal("guard missing after restart", err)
	}
	h, err := rt.Resume(ctx, session.TenantID, id)
	if err != nil {
		t.Fatal(err)
	}
	sub, err := h.Subscribe(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	revoked.Store(true)
	if _, err := sub.Next(ctx); !errors.Is(err, ports.ErrDenied) {
		t.Fatal(err)
	}
	if _, err := rt.Replay(ctx, session.TenantID, id); !errors.Is(err, ports.ErrDenied) {
		t.Fatal(err)
	}
	if _, err := h.Inject(ctx, "next", ports.InboxEntry{Text: "new"}); !errors.Is(err, ports.ErrDenied) {
		t.Fatal(err)
	}
	revoked.Store(false)
	if err := os.Remove(filepath.Join(cfg.KeyDir, "demo", "test.key")); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.Replay(ctx, session.TenantID, id); !errors.Is(err, ports.ErrKeyUnavailable) {
		t.Fatal(err)
	}
}

// 不能复制审批权或绕过未核验写入。核验后只继承已提交的历史，不重做写入。
func TestForkPendingEffect(t *testing.T) {
	ctx := t.Context()
	cfg, count := approvalConfig(t, "write")
	tool := &cfg.Tools[0]
	tool.Class, tool.Idempotency = ports.NonIdempotent, ports.Manual
	tool.Execute = func(context.Context, json.RawMessage) (string, error) {
		count.Add(1)
		return "", errors.New("lost write receipt")
	}
	rt := runtimeFor(t, cfg)
	a := pause(t, rt)
	if _, err := rt.SubmitControl(ctx, forkCommand("pending", replay(t, rt).LastSeq)); !errors.Is(err, ports.ErrInvalidCursor) {
		t.Fatal(err)
	}
	if _, err := rt.SubmitControl(ctx, control(a, "approve", "write", ports.Approve)); !errors.Is(err, ports.ErrUnverified) {
		t.Fatal(err)
	}
	unresolved := replay(t, rt)
	if _, err := rt.SubmitControl(ctx, forkCommand("unknown", unresolved.LastSeq)); !errors.Is(err, ports.ErrUnverified) {
		t.Fatal(err)
	}
	verify := control(a, "verify", "write", ports.VerifyOutcome)
	verify.Reference, verify.Evidence, verify.Conclusion = unresolved.Unverified[0], "record/1", ports.ConfirmedSuccess
	submit(t, rt, verify)
	done := replay(t, rt)
	id := submit(t, rt, forkCommand("resolved", done.LastSeq)).ChildSessionID
	if _, err := rt.Resume(ctx, session.TenantID, id); err != nil {
		t.Fatal(err)
	}
	child, err := rt.Replay(ctx, session.TenantID, id)
	if err != nil || child.Pending != nil || len(child.Unverified) != 0 || len(child.Verifications) != 0 ||
		!reflect.DeepEqual(child.Messages, done.Messages) || count.Load() != 1 {
		t.Fatal(err, child, count.Load())
	}
}

type crashForkLog struct {
	ports.SessionLog
	stage string
}

func (l crashForkLog) Create(ctx context.Context, h ports.SessionHeader) (ports.WriteHandle, error) {
	if l.stage == "before" {
		os.Exit(73)
	}
	w, err := l.SessionLog.Create(ctx, h)
	if err == nil && l.stage == "after" {
		os.Exit(74)
	}
	return w, err
}

// 子进程停在分叉首批提交前、提交后未返回回执、回执返回后。两次恢复只认一个新会话。
func TestForkCommitFaults(t *testing.T) {
	cfg := withFork(t)
	if stage := os.Getenv("Z_HARNESS_FORK_STAGE"); stage != "" {
		dir := os.Getenv("Z_HARNESS_FORK_ROOT")
		log, err := jsonl.New(filepath.Join(dir, "data"), filepath.Join(dir, "keys"))
		crashCheck(t, err)
		cfg.Log, cfg.DataDir, cfg.KeyDir = crashForkLog{log, stage}, "", ""
		rt := runtimeFor(t, cfg)
		submit(t, rt, forkCommand("retry", replay(t, rt).LastSeq))
		if stage == "receipt" {
			os.Exit(75)
		}
		t.Fatal("missed creation fault")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	rt := runtimeFor(t, cfg)
	_, err := create(t, rt).Inject(ctx, "first", ports.InboxEntry{Text: "one"})
	crashCheck(t, err)
	crashCheck(t, rt.Close(ctx))
	dir := filepath.Dir(cfg.DataDir)
	for i, stage := range []string{"before", "after", "receipt"} {
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestForkCommitFaults$")
		cmd.Env = append(os.Environ(), "Z_HARNESS_FORK_STAGE="+stage, "Z_HARNESS_FORK_ROOT="+dir)
		out, err := cmd.CombinedOutput()
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 73+i {
			t.Fatalf("stage %s, exit %v %s", stage, err, out)
		}
		files, err := filepath.Glob(filepath.Join(cfg.DataDir, "sessions", string(session.TenantID), "fork-*.jsonl"))
		if err != nil || len(files) != min(i, 1) {
			t.Fatal(stage, files, err)
		}
	}
	rt = runtimeFor(t, cfg)
	parent := replay(t, rt)
	cmd := forkCommand("retry", parent.LastSeq)
	receipt := submit(t, rt, cmd)
	child, err := rt.Replay(ctx, session.TenantID, receipt.ChildSessionID)
	if err != nil || submit(t, rt, cmd) != receipt || child.LastSeq != 2 || !reflect.DeepEqual(child.Messages, parent.Messages) {
		t.Fatal(receipt, child, err)
	}
}
