//go:build linux || darwin

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api/ports"
)

func TestTaskEmptyClaim(t *testing.T) {
	s := newScenario(t, func(_ int, _ []ports.Message) string { return stopReply })
	r, err := s.invoke(context.Background(), "--require", "read:input.txt", "--prompt", "inspect")
	if err == nil || errors.Is(err, ports.ErrConfig) || s.requests.Load() != 2 || r.Status != ports.Completed {
		t.Fatalf("expected a bounded follow-up and an incomplete task, got %d requests, status %q, error %v", s.requests.Load(), r.Status, err)
	}
}

type taskReplay struct {
	ports.ReplayView
	Completion completion `json:"completion"`
}

func (s *scenario) taskReplay(binary string, flags ...string) taskReplay {
	s.t.Helper()
	args := []string{"replay", "--dir", s.dir, "--workspace", s.work, "--session", "sample"}
	raw, err := exec.CommandContext(s.t.Context(), binary, append(args, flags...)...).Output()
	var v taskReplay
	if err != nil || json.Unmarshal(raw, &v) != nil || v.Task == nil {
		s.t.Fatal("checked replay failed", err)
	}
	return v
}

func measured(body string, stream bool) string {
	const usage = `"usage":{"prompt_tokens":11,"completion_tokens":5}`
	if stream {
		return strings.Replace(body, "data: [DONE]", "data: {\"choices\":[],"+usage+"}\n\ndata: [DONE]", 1)
	}
	return strings.TrimSuffix(body, "}") + "," + usage + "}"
}

func TestTaskCLI(t *testing.T) {
	binary := buildCLI(t)
	for _, stream := range []bool{false, true} {
		batch, stop := calls, stopReply
		if stream {
			batch, stop = streamCalls, streamEnd
		}
		for _, mode := range []string{"read", "write", "claim", "reject", "cancel", "drift", "edit", "noop", "hook"} {
			t.Run(fmt.Sprintf("%t/%s", stream, mode), func(t *testing.T) {
				value := rand.Text()
				var target = "output.txt"
				if mode == "edit" || mode == "noop" {
					target = "input.txt"
				}
				requirements := []string{"--require", "read:input.txt"}
				if mode != "read" {
					requirements = append(requirements, "--require", "write:"+target)
				}
				s := compactScenario(t, stream, func(w http.ResponseWriter, n int, raw []byte, m []ports.Message) {
					last := m[len(m)-1]
					reply := stop
					if !bytes.Contains(raw, []byte("read:input.txt")) {
						t.Error("missing task contract")
					}
					switch {
					case mode == "claim":
						if n > 2 || n == 2 && last.Content != "Outstanding requirements: #1 (read) #2 (write). Use structured tools for the missing work or explain the blocker." {
							t.Error("unexpected claim feedback")
						}
					case n == 1:
						if last.Content != "copy" || bytes.Contains(raw, []byte(value)) {
							t.Error("unexpected input")
						}
						reply = batch(tool("read1", "read", `{"path":"input.txt"}`))
					case n == 2:
						var file snapshot
						if last.Role != "tool" || last.ToolCallID != "read1" || json.Unmarshal([]byte(last.Content), &file) != nil || file.Content != value || len(file.Revision) != 64 {
							t.Error("read result mismatch")
						}
						if mode == "edit" || mode == "noop" {
							next := value + "!"
							if mode == "noop" {
								next = value
							}
							reply = batch(tool("change", "edit", fmt.Sprintf(`{"path":"input.txt","revision":%q,"old":%q,"new":%q}`, file.Revision, value, next)))
						}
					case n == 3 && mode == "edit":
						var receipt writeReceipt
						if last.ToolCallID != "change" || json.Unmarshal([]byte(last.Content), &receipt) != nil || !receipt.Changed || receipt.SHA256 != contentDigest(value+"!") {
							t.Error("missing edit receipt")
						}
					case n == 4 && mode == "edit":
						if last.Content != "Outstanding requirements: #1 (read). Use structured tools for the missing work or explain the blocker." {
							t.Error("old read reused")
						}
						reply = batch(tool("read1", "read", `{"path":"input.txt"}`))
					case n == 5 && mode == "edit":
						if last.ToolCallID != "read1" || !strings.Contains(last.Content, value+"!") {
							t.Error("fresh read missing")
						}
					case n == 3:
						if last.Role != "user" || last.Content != "Outstanding requirements: #2 (write). Use structured tools for the missing work or explain the blocker." {
							t.Error("wrong feedback")
						}
						reply = batch(tool("change", "write", fmt.Sprintf(`{"path":"output.txt","revision":"missing","content":%q}`, value)))
					case n == 4 && mode == "write":
						var receipt writeReceipt
						if last.Role != "tool" || last.ToolCallID != "change" || json.Unmarshal([]byte(last.Content), &receipt) != nil || !receipt.Changed || receipt.SHA256 != contentDigest(value) || len(receipt.Revision) != 64 {
							t.Error("wrong write receipt")
						}
					default:
						t.Error("unexpected model request")
					}
					io.WriteString(w, measured(reply, stream))
				})
				writeFixture(t, s.work, "input.txt", value)
				path := filepath.Join(s.work, target)
				base := append(s.flags, "--hook-trace", "--repeat-reminder", "--correct-truncated", "--auto-compact")
				if mode == "hook" {
					base = append(base, "--hook-read-only")
				}
				s.flags = append(base[:len(base):len(base)], requirements...)
				r := s.process(binary, mode != "claim" && mode != "hook", "--prompt", "copy")
				want, status, reason, tools, results := 2, "completed", "satisfied", 1, 1
				switch mode {
				case "read":
					if r.Task.Feedback != 0 {
						t.Fatal("extra feedback")
					}
				case "claim":
					status, reason, tools, results = "blocked", "no_progress", 0, 0
					if r.Task.Feedback != 1 || r.Status != ports.Completed {
						t.Fatal("claim accepted or original stop lost")
					}
				case "hook":
					want, status, reason = 1, "blocked", "read_only"
				default:
					want = 3
					if target == "input.txt" {
						want = 2
					} else if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
						t.Fatal("premature write")
					}
					if r.Completion == nil || r.Completion.Status != "paused" || len(r.Proposals) != 1 || r.Proposals[0].Token == "" || r.Proposals[0].CallID != "change" || int(s.requests.Load()) != want {
						t.Fatal("unexpected approval", r.Status, r.Completion, s.requests.Load())
					}
					token := r.Proposals[0].Token
					resumed := s.process(binary, true, "--action", "resume")
					if resumed.Proposals[0].Token != token || resumed.LastSeq != r.LastSeq || int(s.requests.Load()) != want {
						t.Fatal("resume changed proposal")
					}
					if mode == "write" {
						before := s.flags
						for _, other := range [][]string{nil, {"--require", "write:output.txt", "--require", "read:input.txt"}, {"--require", "read:input.txt"}} {
							s.flags = append(base[:len(base):len(base)], other...)
							s.process(binary, false, "--action", "resume")
							s.process(binary, false, "--action", "approve", "--token", token)
							args := []string{"replay", "--dir", s.dir, "--session", "sample"}
							if len(other) > 0 {
								args = append(args, "--workspace", s.work)
							}
							if exec.CommandContext(t.Context(), binary, append(args, other...)...).Run() == nil {
								t.Fatal("unbound replay")
							}
						}
						s.flags = before
						if s.taskReplay(binary, requirements...).LastSeq != r.LastSeq {
							t.Fatal("mismatch changed log")
						}
					}
					switch mode {
					case "reject":
						r = s.process(binary, false, "--action", "reject", "--token", token)
						status, reason, results = "blocked", "approval_rejected", 2
					case "cancel":
						r = s.process(binary, true, "--action", "cancel", "--token", r.Cancel)
						status, reason, results = "blocked", "canceled", 2
					case "drift":
						writeFixture(t, s.work, "input.txt", "different")
						s.process(binary, false, "--action", "approve", "--token", token)
						r = s.process(binary, true, "--action", "pending")
						status, reason = "blocked", "input_changed"
					case "noop":
						r = s.process(binary, false, "--action", "approve", "--token", token)
						status, reason, tools, results = "blocked", "unchanged", 2, 2
					default:
						r = s.process(binary, true, "--action", "approve", "--token", token)
						s.process(binary, false, "--action", "approve", "--token", token)
						want, tools, results = 4, 2, 2
						expected := value
						if mode == "edit" {
							want, tools, results, expected = 5, 3, 3, value+"!"
						}
						b, err := os.ReadFile(path)
						if err != nil || string(b) != expected {
							t.Fatal("approved bytes differ")
						}
					}
				}
				v := s.taskReplay(binary, requirements...)
				if r.Completion == nil || r.Completion.Status != status || r.Completion.Reason != reason || v.Completion.Status != status || v.Completion.Reason != reason || v.LastSeq != r.LastSeq ||
					v.Task.Steps != want || len(v.Task.Attempts) != want || int(s.requests.Load()) != want || v.Task.ToolDispatches != tools || v.Task.ToolResults != results || v.ChargedTokens != int64(16*want) || v.EstimatedAttempts != 0 {
					t.Fatalf("unexpected stop mode %s, status %s reason %s, requests %d steps %d tools %d/%d charged %d", mode, v.Completion.Status, v.Completion.Reason, s.requests.Load(), v.Task.Steps, v.Task.ToolDispatches, v.Task.ToolResults, v.ChargedTokens)
				}
				for i, a := range v.Task.Attempts {
					if a.Step != i+1 || a.Reserved < 1024 || !a.Dispatched || a.Usage == nil || *a.Usage != (ports.Usage{InputTokens: 11, OutputTokens: 5}) || a.Outcome != "succeeded" {
						t.Fatal("invalid attempt ledger")
					}
				}
				if status == "blocked" && target != "input.txt" {
					if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
						t.Fatal("blocked task changed file")
					}
				}
				if mode == "write" || mode == "read" || mode == "edit" {
					if mode == "read" {
						path = filepath.Join(s.work, "input.txt")
					}
					writeFixture(t, s.work, filepath.Base(path), "external")
					changed := s.taskReplay(binary, requirements...)
					if changed.TaskHistory[len(changed.TaskHistory)-1].Status != "completed" || changed.Completion.Reason != "input_changed" || changed.LastSeq != v.LastSeq {
						t.Fatal("history changed or stale success")
					}
					if b, err := os.ReadFile(path); err != nil || string(b) != "external" {
						t.Fatal("replay wrote file")
					}
				}
				args := []string{"replay", "--dir", s.dir, "--workspace", s.work, "--session", "sample", "--after", strconv.Itoa(int(v.LastSeq))}
				b, err := exec.CommandContext(t.Context(), binary, append(args, requirements...)...).Output()
				var page ports.ProgressPage
				if err != nil || json.Unmarshal(b, &page) != nil || len(page.Events) != 0 || page.LastSeq != v.LastSeq || int(s.requests.Load()) != want {
					t.Fatal("suffix redelivery")
				}
				t.Logf("HTTP requests=%d steps=%d measured input=%d output=%d estimates=0 tool dispatches=%d commits=%d result=%s", s.requests.Load(), v.Task.Steps, 11*want, 5*want, tools, results, reason)
			})
		}
	}
}

func TestTaskLimits(t *testing.T) {
	binary := buildCLI(t)
	for _, stream := range []bool{false, true} {
		batch, stop := calls, stopReply
		if stream {
			batch, stop = streamCalls, streamEnd
		}
		for _, mode := range []string{"feedback", "isolation", "compact", "correction", "budget", "retry", "steps"} {
			t.Run(fmt.Sprintf("%t/%s", stream, mode), func(t *testing.T) {
				s := compactScenario(t, stream, func(w http.ResponseWriter, n int, raw []byte, m []ports.Message) {
					reply := stop
					switch mode {
					case "feedback":
						if n == 2 || n == 4 {
							name := map[int]string{2: "a", 4: "b"}[n]
							reply = batch(tool("same", "read", fmt.Sprintf(`{"path":"%s.go"}`, name)))
						}
						if n == 4 && !strings.Contains(m[len(m)-1].Content, "#2 (read) #3 (read)") {
							t.Error("wrong second feedback")
						}
					case "isolation":
						if n == 1 {
							reply = batch(readCall(1))
						}
					case "compact":
						if n <= 3 {
							reply = batch(readCall(n))
						}
						if n == 4 {
							expectNotice(t, m, "read", 3, 3)
							reply = windowError
							if stream {
								reply = "event: error\ndata: " + windowError + "\n\n"
							}
						}
						if n == 5 {
							expectNotice(t, m, "read", 3, 3)
							if bytes.Count(raw, []byte(summaryMarker)) != 2 {
								t.Error("missing smaller recovery")
							}
						}
					case "correction":
						if n == 1 || n == 3 {
							reply = cutBatch(stream)
						}
						if n == 2 && !strings.Contains(m[0].Content, "complete") {
							t.Error("no fresh correction")
						}
					case "retry":
						w.WriteHeader(503)
						return
					case "steps":
						if n < 24 {
							reply = batch(readCall(n))
						}
					}
					io.WriteString(w, reply)
				})
				for _, name := range []string{"a.go", "b.go", "c.go"} {
					content := "local"
					if mode == "compact" {
						content = strings.Repeat("ordinary local\n", 220) + "Pending: hinge-X\n"
					}
					writeFixture(t, s.work, name, content)
				}
				args := []string{"--require", "read:a.go"}
				if mode == "feedback" || mode == "steps" {
					args = append(args, "--require", "read:b.go", "--require", "read:c.go")
				}
				if mode == "budget" {
					s.flags = append(s.flags, "--token-budget", "4096", "--byte-upper-bound")
				}
				s.flags = append(s.flags, "--hook-trace", "--repeat-reminder", "--correct-truncated", "--auto-compact")
				s.flags = append(s.flags, args...)
				r, trace := s.processTrace(binary, mode == "compact" || mode == "isolation", "--prompt", "inspect")
				want := map[string]int{"feedback": 5, "isolation": 4, "compact": 5, "correction": 3, "budget": 1, "retry": 1, "steps": 24}[mode]
				if mode == "isolation" {
					if r.Completion.Status != "completed" {
						t.Fatal("initial task incomplete")
					}
					previous := r.Task.ID
					r = s.process(binary, false, "--action", "resume", "--prompt", "again")
					if r.Task.ID == previous || r.Task.Steps != 2 || r.Task.ToolResults != 0 || r.Completion.Reason != "no_progress" {
						t.Fatal("previous task credited")
					}
				}
				v := s.taskReplay(binary, args...)
				if int(s.requests.Load()) != want || v.Task.Steps != r.Task.Steps || v.ChargedTokens != r.ChargedTokens {
					t.Fatal("wrong request or usage count", s.requests.Load(), r.Status)
				}
				if mode != "isolation" && len(v.Task.Attempts) != want {
					t.Fatal("wrong attempt count")
				}
				switch mode {
				case "feedback":
					if v.Task.Feedback != 2 || v.Completion.Reason != "feedback_limit" || len(v.Completion.Missing) != 1 || v.Completion.Missing[0].Number != 3 {
						t.Fatal("feedback limit lost")
					}
				case "steps":
					if v.Task.Steps != 24 || v.Completion.Reason != "step_limit" || v.Task.Feedback != 0 {
						t.Fatal("insufficient remaining steps")
					}
				case "compact":
					if !v.Task.WindowRecovered || v.Completion.Status != "completed" || v.EstimatedAttempts != 5 || strings.Count(trace, "TOOL_REPEAT") != 1 {
						t.Fatal("lost summary or usage")
					}
				case "correction":
					if !v.Task.CorrectionUsed || v.Task.Feedback != 1 || v.Task.ToolDispatches != 0 || len(r.Proposals) != 0 || v.Status != ports.Failed {
						t.Fatal("correction allowance reset")
					}
				case "budget":
					if v.Task.Feedback != 1 || v.Status != ports.Failed || v.ChargedTokens != v.Task.Attempts[0].Reserved || v.EstimatedAttempts != 1 {
						t.Fatal("invalid reservation or repeated charge")
					}
				case "retry":
					if v.Task.Feedback != 0 || v.EstimatedAttempts != 1 || v.Status != ports.Failed {
						t.Fatal("unexpected retry")
					}
				}
				t.Logf("HTTP requests=%d task steps=%d estimates=%d session tokens=%d result=%s", s.requests.Load(), v.Task.Steps, v.EstimatedAttempts, v.ChargedTokens, v.Completion.Reason)
			})
		}
	}
}

func TestTaskLive(t *testing.T) {
	binary := buildCLI(t)
	s := liveScenario(t, func(n int, m []ports.Message) string {
		switch n {
		case 1:
			return streamCalls(readCall(1))
		case 2:
			return streamCalls(tool("one", "write", createFile))
		case 3:
			if m[len(m)-1].Content != "adjust" {
				t.Error("steer lost")
			}
		case 4:
			if m[len(m)-1].Content != "another" {
				t.Error("feedback displaced follow-up")
			}
		case 5:
			if !strings.Contains(m[len(m)-1].Content, "#1 (read) #2 (read)") {
				t.Error("earlier evidence reused")
			}
		default:
			t.Error("unexpected request")
		}
		return streamEnd
	})
	writeFixture(t, s.work, "a.go", "package a")
	args := []string{"--require", "read:a.go", "--require", "read:b.go"}
	s.flags = append(s.flags, args...)
	p := launchCLI(t, binary, append(s.flags, "--live", "--prompt", "start")...)
	id := p.review("write")
	for _, line := range []string{"/steer adjust", "/follow another"} {
		p.send(line)
		p.until(`"type":"queued"`)
	}
	p.send("/approve " + id)
	p.finish(false)
	v := s.taskReplay(binary, args...)
	for id := range v.Receipts {
		if strings.Contains(p.out.String(), string(id)) {
			t.Fatal("control reference exposed in live report")
		}
	}
	if len(v.TaskHistory) != 3 || v.TaskHistory[0].Reason != "follow_up_queued" || len(v.TaskHistory[0].Missing) != 1 ||
		v.TaskHistory[1].Task == v.TaskHistory[0].Task || v.TaskHistory[2].Reason != "no_progress" || s.requests.Load() != 5 {
		t.Fatal("incorrect task handoff")
	}
}

func TestTaskRequirements(t *testing.T) {
	s := newScenario(t, func(int, []ports.Message) string { return stopReply })
	for _, raw := range []string{"", "bad", "read:", "check:a", "read:/abs", "write:C:/abs", "read:.", "write:..", "read:x//y", "read:x/../y", "read:x/./y", "read:.git/config", "read:a\\b", "read:x/", "read:x\n", "read:" + strings.Repeat("a", 513)} {
		if _, err := s.invoke(t.Context(), "--prompt", "x", "--require", raw); err == nil {
			t.Fatal("invalid requirement accepted")
		}
	}
	for _, more := range [][]string{{"--require", "read:a"}, {"--go-test"}} {
		if _, err := s.invoke(t.Context(), append([]string{"--prompt", "x", "--require", "read:a"}, more...)...); err == nil {
			t.Fatal("invalid combination accepted")
		}
	}
	flags := []string{"--prompt", "x"}
	for i := range 17 {
		flags = append(flags, "--require", "read:"+strconv.Itoa(i))
	}
	if _, err := s.invoke(t.Context(), flags...); err == nil || s.requests.Load() != 0 {
		t.Fatal("invalid flags dispatched")
	}
	r, err := s.invoke(t.Context(), flags[:len(flags)-2]...)
	if err == nil || r.Completion == nil || len(r.Completion.Missing) != 16 || s.requests.Load() != 2 {
		t.Fatal("16 item task not checked")
	}
}

func TestTaskEvidence(t *testing.T) {
	a := ports.ToolCall{ID: "a", Name: "read", Arguments: json.RawMessage(readA)}
	b := a
	b.ID = "b"
	group := ports.Message{Role: "assistant", ToolCalls: []ports.ToolCall{a, b}}
	single := ports.Message{Role: "assistant", ToolCalls: []ports.ToolCall{a}}
	x := ports.Message{Role: "tool", ToolCallID: "a", Content: `{"revision":"missing","content":""}`}
	y := x
	y.ToolCallID = "b"
	wrong := x
	wrong.Content = `{"revision":"missing"}`
	for _, history := range [][]ports.Message{{group, x}, {group, y, x}, {group, x, x}, {group, x, single, y}, {single, wrong}, {single, x, x}, {x}} {
		if collectEvidence(history, make(map[string]*fileEvidence)) == "" {
			t.Fatal("invalid evidence accepted")
		}
	}
	if collectEvidence([]ports.Message{group, x, y, single, x}, make(map[string]*fileEvidence)) != "" {
		t.Fatal("valid separate batches rejected")
	}
}

func TestTaskApprovalRecovery(t *testing.T) {
	const crash = 76
	if args := flag.Args(); len(args) == 7 && args[0] == "lose-receipt" {
		s := &scenario{work: args[1], dir: args[2], endpoint: args[3]}
		cfg := s.config()
		cfg.HTTP.Stream = args[4] == "true"
		w, err := openWorkspace(s.work, s.dir)
		if err != nil {
			t.Fatal(err)
		}
		defer w.close()
		w.configure(&cfg, "sample")
		o := codeOptions{action: "approve", token: args[5], requirements: []string{"write:new.go"}}
		if args[6] == "goal_unknown" {
			o.goal, o.rounds, o.roundSteps, o.steps, o.goalTimeout = true, 8, 6, 24, 15*time.Minute
		}
		if err = w.enableChecks(&cfg, o); err != nil {
			t.Fatal(err)
		}
		var decision ports.ControlCommand
		cfg.AuthorizeControl = func(_ context.Context, c ports.ControlCommand) error {
			if c != decision || c.Kind != ports.Approve {
				return ports.ErrDenied
			}
			return nil
		}
		for i, spec := range cfg.Tools {
			if spec.Definition.Name == "write" {
				cfg.Tools[i].Execute = func(ctx context.Context, args json.RawMessage) (string, error) {
					result, err := spec.Execute(ctx, args)
					var receipt writeReceipt
					if err == nil && exactResult(result, &receipt) && receipt.Changed {
						os.Exit(crash)
					}
					return result, err
				}
			}
		}
		rt, err := core.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close(context.Background())
		w.taskHistory = func(ctx context.Context) (ports.ReplayView, error) { return rt.Replay(ctx, "local", "sample") }
		v, err := rt.Replay(t.Context(), "local", "sample")
		if err != nil || v.Pending == nil {
			t.Fatal("missing pending call", err)
		}
		w.deadline = v.Pending.Deadline
		decision, err = o.control(v, w.report(v))
		if err != nil {
			t.Fatal(err)
		}
		_, err = rt.SubmitControl(t.Context(), decision)
		t.Fatal("expected crash", err)
	}
	binary := buildCLI(t)
	for _, stream := range []bool{false, true} {
		for _, mode := range []string{"expired", "unknown", "goal_unknown", "existing_unknown"} {
			t.Run(fmt.Sprintf("%t/%s", stream, mode), func(t *testing.T) {
				args := []string{"--require", "write:new.go"}
				if mode == "goal_unknown" {
					args = append([]string{"--goal"}, args...)
				}
				batch := calls
				if stream {
					batch = streamCalls
				}
				reads := 0
				if mode == "existing_unknown" {
					reads = 1
				}
				s := compactScenario(t, stream, func(w http.ResponseWriter, n int, _ []byte, m []ports.Message) {
					if n <= reads {
						io.WriteString(w, measured(batch(tool("prior", "read", `{"path":"new.go"}`)), stream))
						return
					}
					if n != reads+1 {
						t.Error("dispatched after approval failure")
					}
					args := createFile
					if reads != 0 {
						var file snapshot
						if !exactResult(m[len(m)-1].Content, &file) || file.Content != "original" {
							t.Error("no original read")
							return
						}
						args = strings.Replace(args, "missing", file.Revision, 1)
					}
					io.WriteString(w, measured(batch(tool("one", "write", args)), stream))
				})
				if reads != 0 {
					writeFixture(t, s.work, "new.go", "original")
				}
				for i, arg := range s.flags {
					if arg == "--endpoint" {
						s.endpoint = s.flags[i+1]
					}
				}
				s.flags = append(s.flags, args...)
				path := filepath.Join(s.work, "new.go")
				if mode == "expired" {
					cfg := s.config()
					cfg.HTTP.Stream = stream
					cfg.Clock = pastClock{}
					o := codeOptions{workspace: s.work, action: "start", requirements: []string{"write:new.go"}}
					var out bytes.Buffer
					err := o.run(t.Context(), cfg, "sample", "create", &out)
					var r codeReport
					if err == nil || json.Unmarshal(out.Bytes(), &r) != nil || r.Completion.Reason != "approval_expired" {
						t.Fatal("expired proposal advertised")
					}
					s.process(binary, false, "--action", "approve", "--token", r.Proposals[0].Token)
					end := s.process(binary, false, "--action", "resume")
					if end.Status != ports.Failed || end.Task.ToolDispatches != 0 || end.Task.ToolResults != 1 || end.Completion.Reason != "approval_timeout" {
						t.Fatal("expiry not settled")
					}
				} else {
					p := s.process(binary, true, "--prompt", "create")
					child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestTaskApprovalRecovery$", "--", "lose-receipt", s.work, s.dir, s.endpoint, strconv.FormatBool(stream), p.Proposals[0].Token, mode)
					var exit *exec.ExitError
					if err := child.Run(); !errors.As(err, &exit) || exit.ExitCode() != crash {
						t.Fatal("crash fixture failed", err)
					}
					lost := s.taskReplay(binary, args...)
					if b, err := os.ReadFile(path); string(b) != "package p" || err != nil || lost.Task.ToolDispatches != reads+1 || lost.Task.ToolResults != reads || lost.Completion.Status != "blocked" {
						t.Fatal("unexpected crash boundary")
					}
					recovered := s.process(binary, false, "--action", "resume")
					if len(recovered.Unverified) != 1 || recovered.Status != ports.NeedsVerification || recovered.Task.ToolResults != reads+1 {
						t.Fatal("unknown write not preserved")
					}
					verify := []string{"--action", "verify", "--token", recovered.Unverified[0].Reference, "--conclusion", "succeeded", "--evidence", "inspection"}
					base := s.flags
					s.flags = s.flags[: len(s.flags)-2 : len(s.flags)-2]
					s.process(binary, false, verify...)
					s.flags = base
					confirmed := s.process(binary, true, verify...)
					if confirmed.Completion.Status != "blocked" || confirmed.Completion.Reason != "outcome_unknown" || confirmed.Verification == nil || confirmed.Verification.Conclusion != ports.ConfirmedSuccess {
						t.Fatal("manual conclusion credited")
					}
					if err := os.Remove(path); err != nil {
						t.Fatal(err)
					}
					s.process(binary, false, "--action", "resume")
				}
				v := s.taskReplay(binary, args...)
				if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) || int(s.requests.Load()) != reads+1 || v.Completion.Status != "blocked" || v.ChargedTokens != int64(reads+1)*16 {
					t.Fatal("repeated effect or request")
				}
			})
		}
	}
}
