package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

func TestContextGuardrails(t *testing.T) {
	m := &contextModel{}
	cfg := contextSetup(t, m)
	var denied atomic.Bool
	cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
		if denied.Load() {
			return ports.ErrDenied
		}
		return nil
	}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	input(t, h, "1")
	v := replay(t, rt)
	edit := h.(api.ContextEditor).EditContext
	build := func(ref, summary string) ports.ContextEdit {
		v := replay(t, rt)
		return ports.ContextEdit{ExpectedSeq: v.LastSeq, BaseVersion: v.Context.Version, Reference: ref, Summary: summary}
	}
	ref := v.Context.References[2]
	if ref == "" {
		t.Fatal("missing source")
	}
	if _, err := edit(t.Context(), build(strings.Repeat("a", 64), "invented")); !errors.Is(err, ports.ErrContextRejected) {
		t.Fatal(err)
	}
	if _, err := edit(t.Context(), build(ref, strings.Repeat("长", 2500))); !errors.Is(err, ports.ErrContextRejected) {
		t.Fatal(err)
	}
	old := build(ref, "old")
	input(t, h, "new")
	if _, err := edit(t.Context(), old); !errors.Is(err, ports.ErrSeqConflict) {
		t.Fatal(err)
	}
	denied.Store(true)
	if _, err := edit(t.Context(), build(ref, "summary")); !errors.Is(err, ports.ErrDenied) {
		t.Fatal(err)
	}
	if got := replay(t, rt); got.Context.Version != 0 || got.Messages[4].Content != "原始约束new" {
		t.Fatal("mutated")
	}
	denied.Store(false)
	seq, err := edit(t.Context(), build(ref, "summary"))
	if err != nil {
		t.Fatal(err)
	}
	got := replay(t, rt)
	if got.Context.Version != 1 || got.Context.LastEdit != seq || got.Context.Messages[2].Role != "tool" || !strings.HasPrefix(got.Context.Messages[2].Content, "summary") {
		t.Fatal("invalid projection")
	}
	if _, err := edit(t.Context(), build(got.Context.References[2], "a longer summary")); !errors.Is(err, ports.ErrContextRejected) {
		t.Fatal("not shorter", err)
	}
	got = replay(t, rt)
	denied.Store(true)
	if _, err = edit(t.Context(), ports.ContextEdit{ExpectedSeq: got.LastSeq, BaseVersion: 1, RevertsSeq: seq}); !errors.Is(err, ports.ErrDenied) {
		t.Fatal(err)
	}
}

func TestConcurrentContextEdit(t *testing.T) {
	m := &contextModel{}
	cfg := contextSetup(t, m)
	started, release := make(chan struct{}), make(chan struct{})
	cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
		close(started)
		<-release
		return nil
	}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	input(t, h, "1")
	v := replay(t, rt)
	result := make(chan error, 1)
	go func() {
		_, err := h.(api.ContextEditor).EditContext(t.Context(), ports.ContextEdit{ExpectedSeq: v.LastSeq, Reference: v.Context.References[2], Summary: "old"})
		result <- err
	}()
	<-started
	input(t, h, "correction")
	close(release)
	if err := <-result; !errors.Is(err, ports.ErrSeqConflict) {
		t.Fatal(err)
	}
	if v := replay(t, rt); v.Context.Version != 0 || v.Messages[4].Content != "原始约束correction" {
		t.Fatal("lost correction")
	}
}

func TestContextTools(t *testing.T) {
	for _, mode := range []string{"ok", "revoked", "outside", "foreign", "duplicate"} {
		t.Run(mode, func(t *testing.T) {
			m := &contextModel{}
			cfg := contextSetup(t, m)
			cfg.Context = ports.ContextOptions{Tools: true, ExcerptBytes: 256}
			cfg.MaxToolResultBytes = 1024
			var reads int
			cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
				if a.Operation == "read" {
					// 摘录及摘要交付需另授原结果读取权，不计入 9 字节的受控读回。
					if a.SourceSessionID == "test" && a.ToolCallID == "reused" && a.Offset == 0 && a.Limit == 6000 {
						return nil
					}
					reads++
					if mode == "revoked" || a.SourceSessionID != "test" || a.ToolCallID != "reused" || a.Offset != 4500 || a.Limit != 9 {
						return ports.ErrDenied
					}
				}
				return nil
			}
			var ref string
			m.respond = func(n int, r ports.ModelRequest) (ports.ModelResponse, error) {
				switch n {
				case 1:
					return callContext("lookup", "{}"), nil
				case 3:
					_, suffix, ok := strings.Cut(r.Messages[2].Content, "[ref:")
					if !ok {
						return ports.ModelResponse{}, ports.ErrModelProtocol
					}
					ref = strings.TrimSuffix(suffix, "]")
					if mode == "foreign" {
						ref = strings.Repeat("a", 64)
					}
					offset := 4500
					if mode == "outside" {
						offset = 6000
					}
					return callContext("context_read", fmt.Sprintf(`{"reference":%q,"offset":%d,"limit":9}`, ref, offset)), nil
				case 4:
					if mode == "ok" || mode == "duplicate" {
						resp := callContext("context_propose", fmt.Sprintf(`{"reference":%q,"summary":"片段"}`, ref))
						if mode == "duplicate" {
							second := resp.ToolCalls[0]
							second.ID = "another-proposal"
							resp.ToolCalls = append(resp.ToolCalls, second)
						}
						return resp, nil
					}
				}
				return contextDone(), nil
			}
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			input(t, h, "1")
			input(t, h, "2")
			v := replay(t, rt)
			read := v.Messages[6]
			if mode == "ok" {
				if reads < 2 || read.Content != "测测测" || v.Context.Version != 2 || !strings.HasPrefix(v.Context.Messages[2].Content, "片段") {
					t.Fatal(read, reads, v.Context.Version)
				}
			} else if mode == "duplicate" {
				if reads < 2 || v.Context.Version != 1 || len(m.requests) != 5 {
					t.Fatal("multiple proposals", reads, v.Context.Version)
				}
			} else if strings.Contains(read.Content, "测") || v.Context.Version != 1 {
				t.Fatal("unauthorized result", read)
			}
			sub, err := h.Subscribe(t.Context(), 0)
			if err != nil {
				t.Fatal(err)
			}
			defer sub.Close()
			var dispatch, results, readDispatch int
			for range v.LastSeq {
				e, err := sub.Next(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				switch e.Type {
				case "tool/dispatch-recorded":
					dispatch++
					var dispatched struct{ Call ports.ToolCall }
					if err := json.Unmarshal(e.Payload, &dispatched); err != nil {
						t.Fatal(err)
					}
					if dispatched.Call.Name == "context_read" {
						readDispatch++
					}
				case "tool/result-committed":
					results++
				}
			}
			if dispatch < 2 || dispatch != results || readDispatch != 1 {
				t.Fatal(dispatch, results, readDispatch)
			}
		})
	}
}

type contextObserver func(ports.Observation)

func (f contextObserver) Observe(o ports.Observation) { f(o) }

// 进程刚提交整理事件，下一批尚未提交就退出。两次恢复都不能重复工具或推理。
func TestContextRecovery(t *testing.T) {
	root := os.Getenv("HARNESS_TEST_EDIT_CRASH")
	worker := root != ""
	if !worker {
		root = t.TempDir()
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestContextRecovery$")
		cmd.Env = append(os.Environ(), "HARNESS_TEST_EDIT_CRASH="+root)
		out, err := cmd.CombinedOutput()
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 76 {
			t.Fatal(err, string(out))
		}
	}
	m := &contextModel{}
	cfg := contextSetup(t, m)
	cfg.DataDir, cfg.KeyDir = filepath.Join(root, "log"), filepath.Join(root, "keys")
	cfg.Context.ExcerptBytes = 128
	var count atomic.Int32
	cfg.Tools[0].Execute = func(context.Context, json.RawMessage) (string, error) {
		count.Add(1)
		return strings.Repeat("x", 6000), nil
	}
	if worker {
		cfg.Observer = contextObserver(func(o ports.Observation) {
			if o.Type == "context/compaction-applied" && count.Load() == 1 && len(m.requests) == 2 {
				os.Exit(76)
			}
		})
		h := create(t, runtimeFor(t, cfg))
		input(t, h, "1")
		input(t, h, "2")
		t.Fatal("no breakpoint")
	}
	rt := runtimeFor(t, cfg)
	before := replay(t, rt)
	if before.Context.Version != 1 || before.Context.LastEdit != before.LastSeq || len(before.Messages) != 4 {
		t.Fatal("unexpected boundary")
	}
	for range 2 {
		h, err := rt.Resume(t.Context(), session.TenantID, session.SessionID)
		if err != nil {
			t.Fatal(err)
		}
		if err = h.Dispose(t.Context()); err != nil {
			t.Fatal(err)
		}
		v := replay(t, rt)
		if v.Context.Version != 1 || len(v.Messages) != 4 || len(m.requests) != 0 || count.Load() != 0 || v.Status != ports.Interrupted {
			t.Fatal(v.Status)
		}
	}
}

func TestContextBranch(t *testing.T) {
	ctx := t.Context()
	m := &contextModel{}
	cfg := contextSetup(t, m)
	cfg.Context.ExcerptBytes = 256
	cfg.AuthorizeControl = withFork(t).AuthorizeControl
	var revoked atomic.Bool
	cfg.AuthorizeForkSource = func(context.Context, ports.TenantID, ports.ForkOrigin) error {
		if revoked.Load() {
			return ports.ErrDenied
		}
		return nil
	}
	rt := runtimeFor(t, cfg)
	parent := create(t, rt)
	input(t, parent, "1")
	input(t, parent, "2")
	seed := replay(t, rt)
	id := submit(t, rt, forkCommand("context-child", seed.LastSeq)).ChildSessionID
	child, err := rt.Resume(ctx, session.TenantID, id)
	if err != nil {
		t.Fatal(err)
	}
	edit := child.(api.ContextEditor).EditContext
	view := func() ports.ReplayView {
		v, err := rt.Replay(ctx, session.TenantID, id)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	v := view()
	ref := v.Context.References[2]
	if ref == "" || ref == seed.Context.References[2] || v.Context.Version != 1 || v.Context.LastEdit != 0 ||
		v.Fork.ProjectionVersion != 1 || !strings.Contains(v.Context.Messages[2].Content, ref) {
		t.Fatal("source mapping")
	}
	e := ports.ContextEdit{ExpectedSeq: v.LastSeq, BaseVersion: 1, Reference: seed.Context.References[2], Summary: "smaller"}
	if _, err = edit(ctx, e); !errors.Is(err, ports.ErrContextRejected) {
		t.Fatal("accepted parent reference", err)
	}
	e.ExpectedSeq, e.Reference = view().LastSeq, ref
	revoked.Store(true)
	if _, err = edit(ctx, e); !errors.Is(err, ports.ErrDenied) {
		t.Fatal("revoked source", err)
	}
	revoked.Store(false)
	if _, err = edit(ctx, e); err != nil {
		t.Fatal(err)
	}
	input(t, child, "child")
	if view().Context.Version != 2 || replay(t, rt).Context.Version != 1 || !strings.HasPrefix(m.requests[3].Messages[2].Content, "smaller") {
		t.Fatal("branch isolation")
	}
}
