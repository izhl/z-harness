//go:build linux || darwin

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

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

const (
	exitDuringResponse = 71
	exitDuringWrite    = 72
)

// 子进程直接退出，绕过所有 defer 和正常释放流程。父进程仍安装相同适配器，
// 以计数检查重放、恢复和命令去重是否触发外部调用。
type crashProbe struct {
	stopAt   string
	approved atomic.Bool
	calls    atomic.Int32
}

func (p *crashProbe) Prepare(_ context.Context, req ports.ModelRequest) (json.RawMessage, error) {
	p.calls.Add(1)
	return json.Marshal(req)
}

func (p *crashProbe) Send(_ context.Context, _ json.RawMessage, onStart func() error) (ports.ModelResponse, error) {
	p.calls.Add(1)
	if err := onStart(); err != nil {
		return ports.ModelResponse{}, err
	}
	if p.stopAt == "response" {
		os.Exit(exitDuringResponse)
	}
	return ports.ModelResponse{
		FinishReason: "tool_calls",
		ToolCalls:    []ports.ToolCall{{ID: "call-1", Name: "write", Arguments: json.RawMessage(`{}`)}},
	}, nil
}

func (p *crashProbe) execute(context.Context, json.RawMessage) (string, error) {
	p.calls.Add(1)
	if p.stopAt == "write" && p.approved.Load() {
		os.Exit(exitDuringWrite)
	}
	return "", ports.ErrDenied
}

func (p *crashProbe) runtime(t *testing.T, dir string) api.Runtime {
	t.Helper()
	r, err := core.New(api.Options{
		TenantID: "tenant", Subject: "tester", Profile: "crash-v1",
		DataDir: filepath.Join(dir, "data"), KeyDir: filepath.Join(dir, "keys"),
		Model: p,
		Tools: []ports.ToolSpec{{
			Definition: ports.ToolDefinition{Name: "write", Schema: json.RawMessage(`{"type":"object","additionalProperties":false}`)},
			Version:    "v1", Class: ports.NonIdempotent, Execute: p.execute,
		}},
		Policy:           func(context.Context, ports.TenantID, ports.SessionID, ports.ToolCall) error { return nil },
		AuthorizeControl: func(context.Context, ports.ControlCommand) error { return nil },
	})
	crashCheck(t, err)
	t.Cleanup(func() { crashCheck(t, r.Close(context.Background())) })
	return r
}

func crashCheck(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func crashReplay(t *testing.T, r api.Runtime) ports.ReplayView {
	t.Helper()
	v, err := r.Replay(t.Context(), "tenant", "session")
	crashCheck(t, err)
	return v
}

func TestCrashRecovery(t *testing.T) {
	ctx := t.Context()
	input := ports.InboxEntry{Text: "run once"}
	if dir := os.Getenv("Z_HARNESS_CRASH_DIR"); dir != "" {
		p := &crashProbe{stopAt: os.Getenv("Z_HARNESS_CRASH_STAGE")}
		r := p.runtime(t, dir)
		h, err := r.Create(ctx, ports.CreateOptions{TenantID: "tenant", SessionID: "session"})
		crashCheck(t, err)
		got, err := h.Inject(ctx, "turn-1", input)
		crashCheck(t, err)
		v := crashReplay(t, r)
		if got.Status != ports.Paused || v.Pending == nil {
			t.Fatal("write did not pause before approval")
		}
		p.approved.Store(true)
		_, err = r.SubmitControl(ctx, ports.ControlCommand{
			TenantID: "tenant", SessionID: "session", ID: "approve-1", Kind: ports.Approve, Reference: v.Pending.Reference,
		})
		t.Fatalf("approved tool returned unexpectedly: %v", err)
	}
	for _, tc := range []struct {
		stage  string
		code   int
		status ports.Status
	}{
		{"response", exitDuringResponse, ports.Interrupted},
		{"write", exitDuringWrite, ports.NeedsVerification},
	} {
		t.Run(tc.stage, func(t *testing.T) {
			dir := t.TempDir()
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCrashRecovery$")
			cmd.Env = append(os.Environ(), "Z_HARNESS_CRASH_DIR="+dir, "Z_HARNESS_CRASH_STAGE="+tc.stage)
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != tc.code {
				t.Fatalf("unexpected subprocess exit: %v\n%s", err, out)
			}
			p := &crashProbe{}
			r := p.runtime(t, dir)
			before := crashReplay(t, r)
			if before.Status != ports.Running || before.Pending != nil || !reflect.DeepEqual(before, crashReplay(t, r)) {
				t.Fatal("read-only replay changed the interrupted session")
			}
			if tc.stage == "write" && before.Receipts["approve-1"].Status != ports.Completed {
				t.Fatal("tool started before the approval was committed")
			}

			var first ports.ReplayView
			for attempt := 0; attempt < 2; attempt++ {
				h, err := r.Resume(ctx, "tenant", "session")
				crashCheck(t, err)
				v := crashReplay(t, r)
				old := v.Receipts["turn-1"]
				if v.Status != tc.status || old.Status != tc.status || old.Ack != "executed" || v.ChargedTokens <= 0 {
					t.Fatalf("unexpected recovery: status=%s receipt=%+v charged=%d", v.Status, old, v.ChargedTokens)
				}
				duplicate, err := h.Inject(ctx, "turn-1", input)
				crashCheck(t, err)
				if duplicate != old {
					t.Fatal("duplicate changed the durable receipt")
				}
				if attempt == 0 {
					first = v
				} else if v.LastSeq != first.LastSeq+2 || old != first.Receipts["turn-1"] || v.ChargedTokens != first.ChargedTokens {
					t.Fatal("repeat resume added more than lease release/acquisition")
				}
				if tc.status == ports.NeedsVerification {
					if len(v.Unverified) != 1 || len(v.Messages) != 3 || v.Messages[2].Content != "outcome_unknown" || v.Messages[2].ToolCallID != "call-1" {
						t.Fatal("missing unknown outcome or verification reference")
					}
					if _, err := h.Inject(ctx, "turn-2", input); !errors.Is(err, ports.ErrUnverified) {
						t.Fatalf("new input allowed before verification: %v", err)
					}
				} else if len(v.Messages) != 1 || len(v.Unverified) != 0 {
					t.Fatal("interrupted model response was committed")
				}
				crashCheck(t, h.Dispose(ctx))
			}
			if tc.status == ports.NeedsVerification {
				verifyCrashOutcome(t, r, first.Unverified[0])
			}
			if n := p.calls.Load(); n != 0 {
				t.Fatalf("recovery invoked model or tool %d times", n)
			}
		})
	}
}

func verifyCrashOutcome(t *testing.T, r api.Runtime, ref string) {
	t.Helper()
	ctx := t.Context()
	c := ports.ControlCommand{
		TenantID: "tenant", SessionID: "session", ID: "check-1", Kind: ports.VerifyOutcome,
		Reference: ref, Evidence: "verified externally",
	}
	receipt, err := r.SubmitControl(ctx, c)
	crashCheck(t, err)
	v := crashReplay(t, r)
	if receipt.Status != ports.Completed || receipt.Output != "verified" || len(v.Unverified) != 0 || v.Status != ports.Interrupted {
		t.Fatal("verification did not clear the pending outcome")
	}
	again, err := r.SubmitControl(ctx, c)
	crashCheck(t, err)
	if again != receipt || crashReplay(t, r).LastSeq != v.LastSeq {
		t.Fatal("verification repeated on duplicate command")
	}
	c.Evidence = "different evidence"
	if _, err := r.SubmitControl(ctx, c); !errors.Is(err, ports.ErrCommandConflict) {
		t.Fatalf("changed verification reused the same command ID: %v", err)
	}
}
