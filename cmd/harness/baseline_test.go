//go:build linux || darwin

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/sessionlog/jsonl"
)

func TestTaskWriteBaseline(t *testing.T) {
	binary := buildCLI(t)
	for _, mode := range []string{"prompt", "batch", "follow", "chain"} {
		t.Run(mode, func(t *testing.T) {
			live := mode == "follow"
			batch, stop := calls, stopReply
			flags := []string{"--require", "write:a.go"}
			if live {
				flags = append(flags, "--goal")
				batch, stop = streamCalls, streamEnd
			}
			gate := make(chan struct{})
			s := compactScenario(t, live, func(w http.ResponseWriter, n int, _ []byte, m []ports.Message) {
				last := m[len(m)-1]
				switch {
				case n == 1 || mode == "chain" && n == 4:
					io.WriteString(w, batch(readCall(n)))
					return
				case n == 2 && live:
					io.WriteString(w, "data: "+`{"choices":[{"delta":{"content":"prefix"}}]}`+"\n\n")
					w.(http.Flusher).Flush()
					select {
					case <-gate:
					case <-time.After(15 * time.Second):
						t.Error("no queued follow-up")
						return
					}
				case n == 2 || n == 3 && !live || n == 7 && mode == "chain":
				case n == 6 && mode == "chain":
					var receipt writeReceipt
					if !exactResult(last.Content, &receipt) || !receipt.Changed {
						t.Error("no verified change")
						return
					}
					io.WriteString(w, batch(tool("change", "edit", fmt.Sprintf(`{"path":"a.go","revision":%q,"old":"second","new":"third"}`, receipt.Revision))))
					return
				default:
					var base snapshot
					for _, msg := range m {
						if msg.Role == "tool" && !exactResult(msg.Content, &base) {
							t.Error("invalid read")
							return
						}
					}
					if base.Content != "first" || len(base.Revision) != 64 || mode != "chain" && last.Content != "next" {
						t.Error("wrong input or prior revision")
						return
					}
					change := tool("change", "write", fmt.Sprintf(`{"path":"a.go","revision":%q,"content":"second"}`, base.Revision))
					if live {
						change = tool("change", "edit", fmt.Sprintf(`{"path":"a.go","revision":%q,"old":"first","new":"second"}`, base.Revision))
					}
					if mode == "batch" {
						io.WriteString(w, batch(readCall(n), change))
						return
					}
					io.WriteString(w, batch(change))
					return
				}
				io.WriteString(w, stop)
			})
			writeFixture(t, s.work, "a.go", "first")
			s.flags = append(s.flags, flags...)
			var r codeReport
			if live {
				p := launchCLI(t, binary, append(s.flags, "--live", "--prompt", "inspect")...)
				p.until("prefix")
				p.send("/follow next")
				p.until(`"type":"queued"`)
				close(gate)
				p.finish(false)
				if json.Unmarshal(p.out.Bytes(), &r) != nil {
					t.Fatal("missing live report")
				}
			} else {
				first := s.process(binary, false, "--prompt", "inspect")
				if first.Task == nil || first.Completion == nil || first.Completion.Reason != "no_progress" || first.Task.ToolDispatches != 1 {
					t.Fatal("missing initial read")
				}
				r = s.process(binary, mode == "chain", "--action", "resume", "--prompt", "next")
				if r.Task == nil || first.Task.ID == r.Task.ID {
					t.Fatal("task boundary missing")
				}
			}
			want, dispatches, content := 4, 0, "first"
			switch mode {
			case "chain":
				for range 2 {
					if len(r.Proposals) != 1 || r.Proposals[0].Blocked != "" {
						t.Fatal("valid change blocked")
					}
					r = s.process(binary, true, "--action", "approve", "--token", r.Proposals[0].Token)
				}
				want, dispatches, content = 7, 3, "third"
			case "batch":
				dispatches = 1
			case "follow":
				want = 3
			}
			v := s.taskReplay(binary, flags...)
			if v.Task.ToolDispatches != dispatches || v.Pending != nil || len(r.Proposals) != 0 || len(v.Inbox) != 0 || r.LastSeq != v.LastSeq ||
				(len(v.PastGoals) == 1) != live || !reflect.DeepEqual(v, s.taskReplay(binary, flags...)) || int(s.requests.Load()) != want {
				t.Fatal("wrong task history or dispatch count", v.Task.ToolDispatches, s.requests.Load())
			}
			if mode == "chain" {
				if v.Completion.Status != "completed" || v.Task.ToolResults != 3 {
					t.Fatal("lost write chain")
				}
			} else if r.Completion == nil || r.Completion.Reason != "read_before_write" || !strings.Contains(r.Completion.Hint, "separate") ||
				v.Task.Failure != r.Completion.Reason || v.Completion.Reason != r.Completion.Reason || v.Task.ToolResults != dispatches+1 {
				t.Fatal("missing read guidance or unexpected tool result")
			}
			if b, err := os.ReadFile(filepath.Join(s.work, "a.go")); err != nil || string(b) != content {
				t.Fatal("wrong file after replay")
			}
		})
	}
}

// Lose the writer immediately after the approval commit, before the new
// owner can recheck policy. The next CLI process uses the real log.
type handoffLog struct {
	ports.SessionLog
	acquired bool
}

func (l *handoffLog) AcquireWrite(ctx context.Context, t ports.TenantID, id ports.SessionID, owner string, ttl time.Duration) (ports.WriteHandle, error) {
	if l.acquired {
		return nil, ports.ErrLocked
	}
	l.acquired = true
	return l.SessionLog.AcquireWrite(ctx, t, id, owner, ttl)
}

func TestTaskLegacyWrite(t *testing.T) {
	binary := buildCLI(t)
	for _, mode := range []string{"pending", "approved", "valid", "replaced"} {
		t.Run(mode, func(t *testing.T) {
			read := mode == "valid" || mode == "replaced"
			base := make(chan snapshot, 1)
			s := newScenario(t, func(n int, _ []ports.Message) string {
				if read && n == 1 {
					return calls(readCall(1))
				}
				if n == 3 && mode == "valid" {
					return stopReply
				}
				if n > 2 || n == 2 && !read {
					t.Error("unexpected dispatch")
					return stopReply
				}
				file := <-base
				return calls(tool("w", "write", fmt.Sprintf(`{"path":"a.go","revision":%q,"content":"after"}`, file.Revision)))
			})
			writeFixture(t, s.work, "a.go", "before")
			flags := []string{"--require", "write:a.go"}
			s.flags = append(s.flags, flags...)
			legacyApproval(t, s, base, mode != "pending")
			path := filepath.Join(s.work, "a.go")
			if mode == "replaced" {
				writeFixture(t, s.work, "other", "before")
				if err := os.Rename(filepath.Join(s.work, "other"), path); err != nil {
					t.Fatal(err)
				}
			}
			v := s.taskReplay(binary, flags...)
			if v.Pending == nil || v.Pending.Resolved() != (mode != "pending") {
				t.Fatal("lost approval state")
			}
			want, tools, content := 1, 0, "before"
			if mode == "pending" {
				p := s.process(binary, true, "--action", "pending")
				if len(p.Proposals) != 1 || p.Proposals[0].Blocked != "read_before_write" || p.Completion.Hint == "" {
					t.Fatal("legacy proposal approvable")
				}
				token := p.Proposals[0].Token
				s.process(binary, false, "--action", "approve", "--token", token)
				if !reflect.DeepEqual(v, s.taskReplay(binary, flags...)) {
					t.Fatal("approval recorded")
				}
				s.process(binary, false, "--action", "reject", "--token", token)
			} else {
				r := s.process(binary, mode == "valid", "--action", "resume")
				if mode == "valid" {
					want, tools, content = 3, 2, "after"
				}
				if mode == "replaced" {
					want, tools = 2, 1
				}
				if r.Task == nil || r.Task.ToolDispatches != tools || (r.Completion.Status == "completed") != (mode == "valid") {
					t.Fatal("invalid resumed change")
				}
			}
			end := s.taskReplay(binary, flags...)
			if b, err := os.ReadFile(path); err != nil || string(b) != content || end.Pending != nil || end.Task.ToolDispatches != tools || int(s.requests.Load()) != want {
				t.Fatal("unexpected handoff effect")
			}
		})
	}
}

func legacyApproval(t *testing.T, s *scenario, base chan<- snapshot, approve bool) {
	t.Helper()
	w, err := openWorkspace(s.work, s.dir)
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	initial, err := w.current("a.go")
	if err != nil {
		t.Fatal(err)
	}
	base <- initial
	cfg := s.config()
	w.configure(&cfg, "sample")
	legacy := cfg.Policy
	if err = w.enableChecks(&cfg, codeOptions{action: "start", requirements: []string{"write:a.go"}}); err != nil {
		t.Fatal(err)
	}
	cfg.Policy = legacy
	store, err := jsonl.New(cfg.DataDir, cfg.KeyDir)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Log = &handoffLog{SessionLog: store}
	cfg.DataDir, cfg.KeyDir = "", ""
	var allowed ports.ControlCommand
	cfg.AuthorizeControl = func(_ context.Context, c ports.ControlCommand) error {
		if c != allowed || c.Kind != ports.Approve {
			return ports.ErrDenied
		}
		return nil
	}
	rt, err := core.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close(context.Background())
	h, err := rt.Create(t.Context(), ports.CreateOptions{TenantID: "local", SessionID: "sample"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = h.Inject(t.Context(), "first", ports.InboxEntry{Text: "change"}); err != nil {
		t.Fatal(err)
	}
	v, err := rt.Replay(t.Context(), "local", "sample")
	if err != nil || v.Pending == nil || len(v.Pending.Items) != 1 {
		t.Fatal("missing legacy approval", err)
	}
	if !approve {
		return
	}
	item := v.Pending.Items[0]
	allowed = ports.ControlCommand{TenantID: "local", SessionID: "sample", Kind: ports.Approve, ID: "approve", Reference: v.Pending.Reference, CallID: item.CallID, ArgumentsHash: item.ArgumentsHash}
	if _, err = rt.SubmitControl(t.Context(), allowed); !errors.Is(err, ports.ErrLocked) {
		t.Fatal("missed handoff", err)
	}
}

// Swap in an equal-content file after the approved intent, before registry
// entry. Even an invocation that only returns a stale result is too late.
func TestTaskWriteEntry(t *testing.T) {
	s := newScenario(t, func(n int, m []ports.Message) string {
		if n == 1 {
			return calls(readCall(n))
		}
		var f snapshot
		if n != 2 || len(m) != 1 || !exactResult(m[0].Content, &f) {
			t.Error("unexpected request")
			return stopReply
		}
		return calls(tool("edit", "edit", fmt.Sprintf(`{"path":"a.go","revision":%q,"old":"before","new":"after"}`, f.Revision)))
	})
	writeFixture(t, s.work, "a.go", "before")
	writeFixture(t, s.work, "other", "before")
	path := filepath.Join(s.work, "a.go")
	other := filepath.Join(s.work, "other")
	cfg := s.config()
	var blocked, returned int
	cfg.Hooks = []ports.LoopHook{{PolicyID: "fixture", Decide: func(_ context.Context, e ports.HookEvent) (ports.HookDecision, error) {
		if e.Stage == ports.HookToolBefore && e.Tool == "edit" {
			return ports.HookAllow, os.Rename(other, path)
		}
		return ports.HookAllow, nil
	}, Observe: func(_ context.Context, e ports.HookEvent) error {
		if e.Tool == "edit" {
			switch e.Stage {
			case ports.HookToolBlocked:
				blocked++
			case ports.HookToolReturn:
				returned++
			}
		}
		return nil
	}}}
	o := codeOptions{action: "start", workspace: s.work, requirements: []string{"write:a.go"}}
	var out bytes.Buffer
	var r codeReport
	if err := o.run(t.Context(), cfg, "sample", "edit", &out); err != nil || json.Unmarshal(out.Bytes(), &r) != nil || len(r.Proposals) != 1 {
		t.Fatal("missing valid proposal", err)
	}
	o.action, o.token = "approve", r.Proposals[0].Token
	out.Reset()
	var end codeReport
	if err := o.run(t.Context(), cfg, "sample", "", &out); err == nil || json.Unmarshal(out.Bytes(), &end) != nil || end.Task == nil ||
		end.Task.ToolDispatches != 2 || end.Task.ToolResults != 2 || blocked != 1 || returned != 0 || s.requests.Load() != 2 {
		t.Fatal("stale call reached executor", err, blocked, returned)
	}
	if b, err := os.ReadFile(path); err != nil || string(b) != "before" {
		t.Fatal("replacement overwritten")
	}
	if _, err := os.Stat(other); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("replacement did not run")
	}
}
