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

func proposalSetup(t *testing.T, m *contextModel, stale bool) api.Options {
	cfg := contextSetup(t, m)
	cfg.Context = ports.ContextOptions{Tools: true, ExcerptBytes: 256}
	cfg.MaxToolResultBytes = 1024
	m.respond = func(n int, r ports.ModelRequest) (ports.ModelResponse, error) {
		switch n {
		case 1:
			return callContext("lookup", "{}"), nil
		case 2:
			_, ref, _ := strings.Cut(r.Messages[2].Content, "[ref:")
			if stale {
				ref = strings.Repeat("a", 64)
			}
			return callContext("context_propose", fmt.Sprintf("{\"reference\":%q,\"summary\":\"short\"}", strings.TrimSuffix(ref, "]"))), nil
		}
		return contextDone(), nil
	}
	return cfg
}

// 独立进程于工具组闭合后或拒绝落盘后退出。恢复时只准派发一次原视图。
func TestProposalRecovery(t *testing.T) {
	for _, stage := range []string{"pending", "rejected", "denied"} {
		t.Run(stage, func(t *testing.T) {
			ctx := t.Context()
			root := os.Getenv("HARNESS_TEST_PROPOSAL_CRASH")
			worker := root != ""
			if !worker {
				root = t.TempDir()
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestProposalRecovery$/^"+stage+"$")
				cmd.Env = append(os.Environ(), "HARNESS_TEST_PROPOSAL_CRASH="+root)
				out, err := cmd.CombinedOutput()
				var exit *exec.ExitError
				if !errors.As(err, &exit) || exit.ExitCode() != 76 {
					t.Fatal(err, string(out))
				}
			}
			m := &contextModel{}
			cfg := proposalSetup(t, m, stage != "denied")
			cfg.DataDir, cfg.KeyDir = filepath.Join(root, "log"), filepath.Join(root, "keys")
			cfg.AuthorizeControl = func(context.Context, ports.ControlCommand) error { return nil }
			var revoked atomic.Bool
			cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
				if a.Operation == "summarize" && stage == "denied" && worker ||
					a.Operation == "read" && a.SourceSessionID == session.SessionID && a.Limit == 6000 && revoked.Load() {
					return ports.ErrDenied
				}
				return nil
			}
			if worker {
				steps := 0
				cfg.Observer = contextObserver(func(o ports.Observation) {
					if o.Type == "step/ended" {
						steps++
					}
					if steps == 2 && (stage == "pending" || o.Type == "policy/decision-recorded") {
						os.Exit(76)
					}
				})
				input(t, create(t, runtimeFor(t, cfg)), "one")
				t.Fatal("missed crash point")
			}
			m.respond = func(int, ports.ModelRequest) (ports.ModelResponse, error) { return contextDone(), nil }
			rt := runtimeFor(t, cfg)
			open := replay(t, rt)
			if open.Context.Version != 0 || len(open.Messages) != 5 || len(open.Context.Messages[2].Content) != 1097 {
				t.Fatal("incorrect crash boundary")
			}
			if _, err := rt.SubmitControl(ctx, forkCommand("open", open.LastSeq)); !errors.Is(err, ports.ErrInvalidCursor) {
				t.Fatal("open parent", err)
			}
			for range 2 {
				h, err := rt.Resume(ctx, session.TenantID, session.SessionID)
				if err != nil {
					t.Fatal(err)
				}
				input(t, h, "one")
				if err := h.Dispose(ctx); err != nil {
					t.Fatal(err)
				}
				v := replay(t, rt)
				if len(m.requests) != 1 || m.requests[0].Messages[2].Content != open.Context.Messages[2].Content ||
					v.Context.Version != 0 || v.Status != ports.Completed || len(v.Messages) != 6 {
					t.Fatalf("recovery changed view or retried: sends=%d status=%s version=%d", len(m.requests), v.Status, v.Context.Version)
				}
			}
			parent := replay(t, rt)
			fork := forkCommand("branch", parent.LastSeq)
			r := submit(t, rt, fork)
			seed, err := rt.Replay(ctx, session.TenantID, r.ChildSessionID)
			if err != nil || seed.ChargedTokens != 0 || seed.Context.Version != 0 || len(seed.Messages) != len(parent.Messages) {
				t.Fatal("incorrect fork seed", err)
			}
			child, err := rt.Resume(ctx, session.TenantID, r.ChildSessionID)
			if err != nil {
				t.Fatal(err)
			}
			revoked.Store(true)
			if _, err = child.Inject(ctx, "child", ports.InboxEntry{Text: "next"}); !errors.Is(err, ports.ErrDenied) || len(m.requests) != 1 {
				t.Fatal("child kept revoked source", err)
			}
			if _, err = rt.SubmitControl(ctx, fork); !errors.Is(err, ports.ErrDenied) {
				t.Fatal("fork receipt without source authority", err)
			}
			revoked.Store(false)
			if submit(t, rt, fork) != r {
				t.Fatal("changed fork receipt")
			}
			input(t, child, "child")
			branch, err := rt.Replay(ctx, session.TenantID, r.ChildSessionID)
			if err != nil || branch.Context.Version != 1 || len(branch.Context.Messages[2].Content) != 330 ||
				len(m.requests) != 2 || branch.ChargedTokens <= 0 || replay(t, rt).ChargedTokens != parent.ChargedTokens {
				t.Fatal("rejection leaked into child", err)
			}
			h, err := rt.Resume(ctx, session.TenantID, session.SessionID)
			if err != nil {
				t.Fatal(err)
			}
			v := replay(t, rt)
			_, err = h.(api.ContextEditor).EditContext(ctx, ports.ContextEdit{ExpectedSeq: v.LastSeq, Reference: v.Context.References[2], Summary: "later"})
			if err != nil || replay(t, rt).Context.Version != 1 {
				t.Fatal("independent edit was blocked", err)
			}
		})
	}
}

type proposalMeter struct{ *contextModel }

func (m proposalMeter) CountInputTokens(_ context.Context, wire json.RawMessage) (int, error) {
	var req ports.ModelRequest
	if err := json.Unmarshal(wire, &req); err != nil {
		return 0, err
	}
	if len(req.Messages) == 5 && len(req.Messages[2].Content) == 1097 {
		return 100, nil
	}
	if len(req.Messages) > 5 && len(req.Messages[2].Content) == 1097 {
		return 20, nil
	}
	return 10, nil
}

func TestProposalOriginalOverLimit(t *testing.T) {
	m := &contextModel{}
	cfg := proposalSetup(t, m, true)
	cfg.Model = proposalMeter{m}
	cfg.MaxTokens = 8
	cfg.Window = ports.Window{Tokens: 80, Revision: "test"}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	r, err := h.Inject(t.Context(), "over", ports.InboxEntry{Text: "over"})
	v := replay(t, rt)
	if !errors.Is(err, ports.ErrModelTooLarge) || r.Status != ports.Failed || len(m.requests) != 2 ||
		v.Context.Version != 0 || len(v.Messages) != 5 || len(v.Context.Messages[2].Content) != 1097 {
		t.Fatal("over-limit original was replaced", r, err, len(m.requests), v.Context.Version)
	}
	input(t, h, "later")
	if len(m.requests) != 3 || replay(t, rt).Context.Version != 1 {
		t.Fatal("rejection leaked across turns", len(m.requests), replay(t, rt).Context.Version)
	}
}

func TestProposalConcurrentCorrection(t *testing.T) {
	m := &contextModel{}
	cfg := proposalSetup(t, m, false)
	var h api.AgentHandle
	cfg.AuthorizeContext = func(ctx context.Context, a ports.ContextAccess) error {
		if a.Operation == "summarize" {
			_, err := h.Inject(ctx, "correction", ports.InboxEntry{Text: "keep original", Mode: ports.Steering})
			return err
		}
		return nil
	}
	rt := runtimeFor(t, cfg)
	h = create(t, rt)
	input(t, h, "one")
	v := replay(t, rt)
	if len(m.requests) != 4 || len(m.requests[2].Messages[2].Content) != 1097 || len(m.requests[3].Messages[2].Content) != 330 ||
		v.Context.Version != 1 || v.Receipts["correction"].Status != ports.Completed || v.Messages[6].Content != "keep original" {
		t.Fatal("lost correction or stale proposal applied", len(m.requests), v.Context.Version, v.Receipts)
	}
}
