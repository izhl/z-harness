//go:build linux || darwin

package main

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

func goalPage(t *testing.T, s *scenario, binary string, flags []string, after ports.EventSeq, valid bool) ports.ProgressPage {
	t.Helper()
	args := []string{"replay", "--dir", s.dir, "--workspace", s.work, "--session", "sample", "--after", fmt.Sprint(after)}
	raw, err := exec.CommandContext(t.Context(), binary, append(args, flags...)...).Output()
	var page struct {
		ports.ProgressPage
		Completion *completion `json:"completion"`
	}
	if !valid {
		if err == nil || len(raw) != 0 {
			t.Fatal("invalid cursor or binding accepted")
		}
		return page.ProgressPage
	}
	if err != nil || json.Unmarshal(raw, &page) != nil || page.Completion == nil || page.Completion.Status != "completed" {
		t.Fatal("goal progress failed", err)
	}
	return page.ProgressPage
}

func TestGoalCLI(t *testing.T) {
	binary := buildCLI(t)
	for _, stream := range []bool{false, true} {
		t.Run(strconv.FormatBool(stream), func(t *testing.T) {
			batch, stop := calls, stopReply
			suffix := strings.ToUpper(rand.Text())
			input, expected := "pond-"+suffix, "POND-"+suffix+"\n"
			if stream {
				batch, stop = streamCalls, streamEnd
				input, expected = "river-"+suffix, "RIVER-"+suffix+"\n"
			}
			stop = strings.Replace(stop, "done", "完成", 1)
			flags := []string{"--goal", "--require", "read:source", "--require", "write:copy", "--require", "read:copy"}
			s := compactScenario(t, stream, func(w http.ResponseWriter, n int, raw []byte, m []ports.Message) {
				last := m[len(m)-1]
				reply := stop
				var file snapshot
				switch n {
				case 1:
					if last.Content != "Uppercase source into copy, append a newline and read it back." || bytes.Contains(raw, []byte(input)) {
						t.Error("unexpected first request")
					}
					reply = batch(tool("one", "read", `{"path":"source"}`))
				case 2:
					if last.Role != "tool" || last.ToolCallID != "one" || json.Unmarshal([]byte(last.Content), &file) != nil || file.Content != input || len(file.Revision) != 64 {
						t.Error("missing source result")
					}
				case 3:
					if last.Role != "user" || last.Content != "Outstanding requirements: #2 (write) #3 (read). Use structured tools for the missing work or explain the blocker." {
						t.Error("wrong first feedback")
					}
					// Transform only the bytes actually delivered by the tool.
					for _, item := range m {
						if item.Role == "tool" && json.Unmarshal([]byte(item.Content), &file) != nil {
							t.Error("invalid read")
						}
					}
					reply = batch(tool("one", "write", fmt.Sprintf(`{"path":"copy","revision":"missing","content":%q}`, strings.ToUpper(file.Content)+"\n")))
				case 4:
					var receipt writeReceipt
					if last.Role != "tool" || last.ToolCallID != "one" || json.Unmarshal([]byte(last.Content), &receipt) != nil || !receipt.Changed || receipt.SHA256 != contentDigest(expected) {
						t.Error("wrong write receipt")
					}
				case 5:
					if last.Role != "user" || last.Content != "Outstanding requirements: #3 (read). Use structured tools for the missing work or explain the blocker." {
						t.Error("wrong second feedback")
					}
					reply = batch(tool("one", "read", `{"path":"copy"}`))
				case 6:
					if last.Role != "tool" || last.ToolCallID != "one" || json.Unmarshal([]byte(last.Content), &file) != nil || file.Content != expected {
						t.Error("missing read-back")
					}
				default:
					t.Error("continued after success")
				}
				io.WriteString(w, measured(reply, stream))
			})
			writeFixture(t, s.work, "source", input)
			s.flags = append(s.flags, flags...)
			r := s.process(binary, true, "--pause-after-round", "--prompt", "Uppercase source into copy, append a newline and read it back.")
			if r.Completion.Reason != "round_boundary" || r.Cancel == "" || r.Task.Goal.Round != 1 || r.Task.Steps != 2 || s.requests.Load() != 2 {
				t.Fatal("pause lost")
			}
			s.process(binary, false, "--action", "resume", "--goal-rounds", "4")
			s.process(binary, false, "--action", "resume", "--goal-timeout", "1m")
			s.process(binary, false, "--action", "resume", "--prompt", "reset")
			if pending := s.process(binary, true, "--action", "pending"); pending.LastSeq != r.LastSeq || pending.Cancel != r.Cancel {
				t.Fatal("read-only status or invalid resume changed intent")
			}
			p := s.process(binary, true, "--action", "resume")
			path := filepath.Join(s.work, "copy")
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) || p.Completion.Reason != "awaiting_approval" || p.Task.Goal.Round != 2 ||
				len(p.Proposals) != 1 || p.Proposals[0].After != expected || p.Proposals[0].Revision != "missing" || p.Proposals[0].Path != "copy" || s.requests.Load() != 3 {
				t.Fatal("invalid or premature write")
			}
			token := p.Proposals[0].Token
			if wait := s.process(binary, true, "--action", "resume"); wait.LastSeq != p.LastSeq || wait.Proposals[0].Token != token || s.requests.Load() != 3 {
				t.Fatal("resume authorized a proposal")
			}
			s.process(binary, false, "--action", "approve", "--token", r.Cancel)
			end := s.process(binary, true, "--action", "approve", "--token", token)
			s.process(binary, false, "--action", "approve", "--token", token)
			v := s.taskReplay(binary, flags...)
			if end.LastSeq != v.LastSeq || !v.Task.Deadline.Equal(r.Task.Deadline) || v.Task.Steps != 6 || v.Task.Limit != 24 || v.Task.Feedback != 2 || v.Task.Goal.MaxRounds != 8 || v.Task.Goal.MaxRoundSteps != 6 ||
				len(v.TaskHistory) != 3 || v.Completion.Status != "completed" || !slices.Equal(v.Completion.Satisfied, []int{1, 2, 3}) || v.Task.ToolDispatches != 3 || v.Task.ToolResults != 3 || v.ChargedTokens != 96 || len(v.Task.Attempts) != 6 {
				t.Fatal("wrong goal totals")
			}
			for i, d := range v.TaskHistory {
				receipt := v.Receipts[d.Turn]
				if d.Task != r.Task.ID || d.Round != i+1 || d.RoundSteps != 2 || d.Steps != 2*(i+1) || !slices.Equal(d.Added, []int{i + 1}) ||
					receipt.Ack != "executed" || receipt.Status != ports.Completed || receipt.Output != "完成" || i > 0 && v.TaskHistory[i-1].Next != d.Turn {
					t.Fatal("missing independent round receipt")
				}
			}
			for i, a := range v.Task.Attempts {
				if a.Step != i+1 || a.Round != i/2+1 || !a.Dispatched || !a.ResponseStarted || !a.Settled || a.Reserved < 1024 || a.Charged != 16 || a.Estimated != 0 || a.Cost != "unknown" || a.Usage == nil ||
					a.Usage.InputTokens != 11 || a.Usage.OutputTokens != 5 || a.Outcome != "succeeded" {
					t.Fatal("attempt accounting mismatch")
				}
			}
			if b, err := os.ReadFile(path); err != nil || !bytes.Equal(b, []byte(expected)) {
				t.Fatal("file differs from expected bytes")
			}
			if next := s.process(binary, true, "--action", "resume"); next.LastSeq != v.LastSeq {
				t.Fatal("terminal resume changed history")
			}
			goalPage(t, s, binary, flags[1:], 0, false)
			goalPage(t, s, binary, []string{"--goal", "--require", "read:copy", "--require", "read:source", "--require", "write:copy"}, 0, false)
			all := goalPage(t, s, binary, flags, 0, true)
			var text strings.Builder
			var results []string
			var starts, ends, approvals int
			for _, e := range all.Events {
				switch e.Type {
				case "assistant/frame-committed":
					text.WriteString(e.Text)
				case "tool/result-committed":
					results = append(results, e.Tool)
				case "turn/started":
					starts++
				case "turn/ended":
					ends++
				case "approval/resolved":
					approvals++
				}
			}
			if starts != 3 || ends != 3 || approvals != 1 || text.String() != "完成完成完成" || !slices.Equal(results, []string{"read", "write", "read"}) || all.LastSeq != v.LastSeq {
				t.Fatal("incorrect committed progress")
			}
			for _, cursor := range []ports.EventSeq{r.LastSeq, p.LastSeq, all.Events[len(all.Events)/2].Seq, v.LastSeq} {
				tail := goalPage(t, s, binary, flags, cursor, true)
				want := slices.DeleteFunc(slices.Clone(all.Events), func(e ports.Progress) bool { return e.Seq <= cursor })
				if !slices.Equal(tail.Events, want) || tail.LastSeq != v.LastSeq {
					t.Fatal("lost or duplicated progress")
				}
			}
			goalPage(t, s, binary, flags, v.LastSeq+1, false)
			if stream {
				p := launchCLI(t, binary, append(s.flags, "--live", "--action", "resume", "--after", fmt.Sprint(r.LastSeq))...)
				p.until(`"code":"satisfied"`)
				p.finish(true)
			}
			writeFixture(t, s.work, "copy", "external")
			changed := s.taskReplay(binary, flags...)
			if changed.Completion.Reason != "input_changed" || len(changed.Completion.Missing) != 2 || changed.LastSeq != v.LastSeq || !reflect.DeepEqual(changed.TaskHistory, v.TaskHistory) || s.requests.Load() != 6 {
				t.Fatal("stale success or replay side effect")
			}
			t.Logf("requests=%d rounds=%d steps=%d feedback=2 receipts=%d approvals=%d tools=3/3 measured=66+30 estimated=0 committed_bytes=%d last_seq=%d", s.requests.Load(), starts, v.Task.Steps, ends, approvals, text.Len(), v.LastSeq)
		})
	}
}

func TestGoalFlags(t *testing.T) {
	s := newScenario(t, func(int, []ports.Message) string { return stopReply })
	for _, flags := range [][]string{
		{"--goal"}, {"--goal-steps", "4"}, {"--pause-after-round"},
		{"--goal", "--go-test", "--require", "read:a"}, {"--goal", "--hook-read-only", "--require", "write:a"},
		{"--goal", "--require", "read:a", "--require", "read:a"}, {"--goal", "--require", "read:../other"},
		{"--goal", "--require", "read:a", "--goal-rounds", "17"}, {"--goal", "--require", "read:a", "--goal-rounds", "0"},
		{"--goal", "--require", "read:a", "--goal-steps", "26"}, {"--goal", "--require", "read:a", "--goal-steps", "0"},
		{"--goal", "--require", "read:a", "--goal-round-steps", "1"}, {"--goal", "--require", "read:a", "--goal-round-steps", "26"},
		{"--goal", "--require", "read:a", "--goal-timeout", "31m"}, {"--goal", "--require", "read:a", "--goal-timeout", "0s"},
	} {
		if _, err := s.invoke(t.Context(), append(flags, "--prompt", "inspect")...); !errors.Is(err, ports.ErrConfig) || s.requests.Load() != 0 {
			t.Fatal("invalid configuration accepted", flags)
		}
	}
}

func TestGoalStops(t *testing.T) {
	binary := buildCLI(t)
	for _, tc := range []struct {
		name, reason string
		want         int
		flags        []string
	}{
		{"claim", "no_progress", 1, nil},
		{"pause_cancel", "canceled", 2, nil},
		{"pause_drift", "input_changed", 2, nil},
		{"rounds", "round_limit", 2, []string{"--goal-rounds", "1"}},
		{"round_steps", "round_step_limit", 2, []string{"--goal-round-steps", "2"}},
		{"one_left", "step_limit", 2, []string{"--goal-steps", "3"}},
		{"restart_limit", "step_limit", 4, []string{"--goal-steps", "4"}},
		{"tokens", "budget_exceeded", 2, []string{"--token-budget", "5300", "--byte-upper-bound"}},
		{"reject", "approval_rejected", 1, nil},
		{"cancel", "canceled", 1, nil},
		{"hook", "denied", 1, []string{"--hook-read-only", "--hook-trace"}},
		{"only_write", "satisfied", 2, nil},
		{"repeat", "no_progress", 4, nil},
		{"regain", "no_progress", 6, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags := []string{"--goal", "--require", "read:a.go", "--require", "read:b.go", "--require", "read:c.go"}
			switch tc.name {
			case "only_write", "reject", "cancel":
				flags = []string{"--goal", "--require", "write:new.go"}
			case "regain":
				flags = []string{"--goal", "--require", "read:a.go", "--require", "write:a.go", "--require", "read:c.go"}
			}
			s := compactScenario(t, false, func(w http.ResponseWriter, n int, _ []byte, m []ports.Message) {
				reply := stopReply
				switch {
				case tc.name == "claim":
				case n == 1 && (tc.name == "only_write" || tc.name == "reject" || tc.name == "cancel" || tc.name == "hook"):
					reply = calls(tool("create", "write", createFile))
				case n == 1 || tc.name == "round_steps" || n == 3 && tc.name == "repeat" || n == 5 && tc.name == "regain":
					reply = calls(readCall(n))
				case n == 3 && tc.name == "restart_limit":
					reply = calls(tool("b", "read", `{"path":"b.go"}`))
				case n == 3 && tc.name == "regain":
					var original snapshot
					for _, msg := range m {
						if msg.Role == "tool" && json.Unmarshal([]byte(msg.Content), &original) != nil {
							t.Error("invalid read")
						}
					}
					reply = calls(tool("write", "write", fmt.Sprintf(`{"path":"a.go","content":"package changed","revision":%q}`, original.Revision)))
				}
				io.WriteString(w, measured(reply, false))
			})
			writeFixture(t, s.work, "a.go", "package a")
			writeFixture(t, s.work, "b.go", "package b")
			s.flags = append(append(s.flags, tc.flags...), flags...)
			switch tc.name {
			case "only_write", "reject", "cancel", "hook", "regain":
				p := s.process(binary, true, "--prompt", "create")
				if len(p.Proposals) != 1 {
					t.Fatal("no review")
				}
				action, token := "approve", p.Proposals[0].Token
				switch tc.name {
				case "cancel":
					action, token = "cancel", p.Cancel
				case "reject":
					action = "reject"
				}
				_, trace := s.processTrace(binary, tc.name == "cancel" || tc.name == "only_write", "--action", action, "--token", token)
				if tc.name == "hook" && !strings.Contains(trace, "hook_denied") {
					t.Fatal("missing hook veto")
				}
			case "restart_limit", "pause_cancel", "pause_drift":
				p := s.process(binary, true, "--prompt", "inspect", "--pause-after-round")
				if p.Cancel == "" || p.Task.Steps != 2 || s.requests.Load() != 2 {
					t.Fatal("no round boundary")
				}
				switch tc.name {
				case "pause_cancel":
					s.process(binary, true, "--action", "cancel", "--token", p.Cancel)
					s.process(binary, false, "--action", "cancel", "--token", p.Cancel)
				case "pause_drift":
					writeFixture(t, s.work, "a.go", "other")
					s.process(binary, false, "--action", "resume")
				default:
					s.process(binary, false, "--action", "resume", "--goal-steps", "6")
					s.process(binary, false, "--action", "resume")
				}
			default:
				s.process(binary, false, "--prompt", "inspect")
			}
			v := s.taskReplay(binary, flags...)
			end := s.process(binary, tc.name == "only_write", "--action", "resume")
			if v.Completion.Reason != tc.reason || int(s.requests.Load()) != tc.want || v.Task.Steps != tc.want || v.ChargedTokens != int64(tc.want*16) || end.LastSeq != v.LastSeq || len(v.Inbox) != 0 {
				t.Fatalf("stop=%s requests=%d steps=%d charged=%d cursor=%d/%d", v.Completion.Reason, s.requests.Load(), v.Task.Steps, v.ChargedTokens, v.LastSeq, end.LastSeq)
			}
			if tc.name == "regain" && (len(v.TaskHistory) != 3 || len(v.TaskHistory[2].Added) != 0 || !slices.Equal(v.Task.Goal.Reached, []int{1, 2}) || v.TaskHistory[1].Missing[0].Number != 1) {
				t.Fatal("old read counted as progress")
			}
			b, err := os.ReadFile(filepath.Join(s.work, "new.go"))
			if tc.name == "only_write" {
				if err != nil || string(b) != "package p" || v.Task.ToolResults != 1 || v.Completion.Status != "completed" {
					t.Fatal("write-only goal required another operation")
				}
			} else if !errors.Is(err, os.ErrNotExist) {
				t.Fatal("unexpected creation")
			}
			if tc.name == "cancel" && (v.Task.ToolDispatches != 0 || v.Task.ToolResults != 1 || v.Messages[len(v.Messages)-1].Content != "not_dispatched") {
				t.Fatal("missing cancellation evidence")
			}
			if tc.name == "pause_cancel" && v.Receipts[v.TaskHistory[0].Next].Status != ports.Canceled {
				t.Fatal("pending command not canceled")
			}
		})
	}
}

func TestGoalRoundBoundary(t *testing.T) {
	for _, n := range []int{8, 9, 12} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			s := newScenario(t, func(i int, _ []ports.Message) string {
				if i%2 == 0 {
					return stopReply
				}
				return calls(tool("r", "read", fmt.Sprintf(`{"path":"item%d"}`, (i+1)/2)))
			})
			s.flags = append(s.flags, "--goal", "--goal-round-steps", "2")
			if n == 12 {
				s.flags = append(s.flags, "--goal-rounds", "16")
			}
			for i := 1; i <= n; i++ {
				name := fmt.Sprintf("item%d", i)
				writeFixture(t, s.work, name, "ok")
				s.flags = append(s.flags, "--require", "read:"+name)
			}
			r, err := s.invoke(t.Context(), "--prompt", "inspect")
			if n == 9 {
				if err == nil || r.Completion.Reason != "round_limit" || r.Task.Goal.Round != 8 || s.requests.Load() != 16 {
					t.Fatal("lost round limit")
				}
			} else if err != nil || r.Completion.Status != "completed" || r.Task.Steps != 2*n || len(r.TaskHistory) != n || len(r.Task.Goal.Reached) != n || int(s.requests.Load()) != 2*n {
				t.Fatal("incorrect last round", err)
			}
		})
	}
}

func TestGoalRecoverySteps(t *testing.T) {
	binary := buildCLI(t)
	for _, stream := range []bool{false, true} {
		for _, cap := range []int{5, 6} {
			t.Run(fmt.Sprintf("%t/%d", stream, cap), func(t *testing.T) {
				batch, stop := calls, stopReply
				if stream {
					batch, stop = streamCalls, streamEnd
				}
				s := compactScenario(t, stream, func(w http.ResponseWriter, n int, raw []byte, m []ports.Message) {
					reply := stop
					if bytes.Contains(raw, []byte("discard.go")) || bytes.Contains(raw, []byte("HIDDEN")) {
						t.Error("discarded data reached the wire")
					}
					switch n {
					case 1:
						reply = cutBatch(stream)
					case 2, 3, 4:
						if n == 2 && !strings.Contains(m[0].Content, "complete") {
							t.Error("correction missing")
						}
						reply = batch(readCall(n))
					case 5:
						reply = windowError
						if stream {
							reply = "event: error\ndata: " + windowError + "\n\n"
						}
					case 6:
						if bytes.Count(raw, []byte(summaryMarker)) != 2 {
							t.Error("no smaller recovery")
						}
					case 7:
						if !strings.Contains(m[len(m)-1].Content, "#2 (read)") {
							t.Error("round feedback missing")
						}
						reply = batch(tool("later", "read", `{"path":"b.go"}`))
					case 8:
					default:
						t.Error("extra request")
					}
					io.WriteString(w, reply)
				})
				writeFixture(t, s.work, "a.go", strings.Repeat("ordinary local\n", 220))
				writeFixture(t, s.work, "b.go", "ok")
				flags := []string{"--goal", "--require", "read:a.go", "--require", "read:b.go"}
				s.flags = append(s.flags, flags...)
				s.flags = append(s.flags, "--goal-round-steps", strconv.Itoa(cap), "--correct-truncated", "--auto-compact")
				r := s.process(binary, cap == 6, "--prompt", "inspect")
				v := s.taskReplay(binary, flags...)
				if !v.Task.CorrectionUsed || v.Task.WindowRecovered != (cap == 6) || v.Task.Steps != int(s.requests.Load()) || len(r.Proposals) != 0 || v.Task.Attempts[0].Charged != 13 || v.Task.Attempts[4].Estimated != v.Task.Attempts[4].Reserved {
					t.Fatal("incorrect recovery accounting")
				}
				if cap == 5 {
					if v.Task.Steps != 5 || v.Task.Goal.Round != 1 || v.Task.ToolDispatches != 3 || v.Completion.Reason != "context_overflow" {
						t.Fatal("window recovery exceeded cap", v.Completion.Reason)
					}
				} else if v.Task.Steps != 8 || v.Task.Goal.Round != 2 || v.Task.ToolDispatches != 4 || len(v.TaskHistory) != 2 || v.TaskHistory[0].RoundSteps != 6 || v.Task.Feedback != 1 || v.Completion.Status != "completed" {
					t.Fatal("extra round on recovery")
				}
			})
		}
	}
}

func TestGoalLiveQueue(t *testing.T) {
	binary := buildCLI(t)
	s := liveScenario(t, func(n int, m []ports.Message) string {
		switch n {
		case 1:
			return streamCalls(readCall(1))
		case 2:
			return streamCalls(tool("w", "write", createFile))
		case 3:
			if m[len(m)-1].Content != "adjust" {
				t.Error("steering displaced")
			}
		case 4:
			if m[len(m)-1].Content != "separate" {
				t.Error("automatic feedback displaced user command")
			}
		default:
			t.Error("unexpected request")
		}
		return streamEnd
	})
	writeFixture(t, s.work, "a.go", "package a")
	flags := []string{"--goal", "--require", "read:a.go", "--require", "write:new.go", "--require", "read:new.go"}
	s.flags = append(s.flags, flags...)
	p := launchCLI(t, binary, append(s.flags, "--live", "--prompt", "start")...)
	id := p.review("write")
	for _, line := range []string{"/steer adjust", "/follow separate"} {
		p.send(line)
		p.until(`"type":"queued"`)
	}
	p.send("/approve " + id)
	p.finish(false)
	v := s.taskReplay(binary, flags...)
	if len(v.PastGoals) != 1 || len(v.TaskHistory) != 2 || v.TaskHistory[0].Reason != "follow_up_queued" || v.TaskHistory[0].Next != "" || v.PastGoals[0].Steps != 3 || v.PastGoals[0].Goal.Round != 1 ||
		!slices.Equal(v.PastGoals[0].Goal.Reached, []int{1, 2}) || v.Task.Steps != 1 || v.Task.ID == v.PastGoals[0].ID || v.Completion.Reason != "no_progress" || len(v.Completion.Missing) != 3 || s.requests.Load() != 4 || v.EstimatedAttempts != 4 {
		t.Fatal("cross-task credit or queue error")
	}
	for id := range v.Receipts {
		if strings.Contains(p.out.String(), string(id)) {
			t.Fatal("control ID exposed")
		}
	}
}

func TestGoalGroup(t *testing.T) {
	binary := buildCLI(t)
	s := newScenario(t, func(_ int, _ []ports.Message) string {
		return calls(tool("a", "write", createFile), tool("b", "write", strings.Replace(createFile, "new.go", "other.go", 1)))
	})
	flags := []string{"--goal", "--require", "write:new.go", "--require", "write:other.go"}
	s.flags = append(s.flags, flags...)
	r := s.process(binary, true, "--prompt", "create")
	if len(r.Proposals) != 2 {
		t.Fatal("missing individual reviews")
	}
	p := s.process(binary, true, "--action", "approve", "--token", r.Proposals[0].Token)
	if p.Task.ToolDispatches != 0 || p.Proposals[0].Decision != "approved" || p.Proposals[1].Decision != "" {
		t.Fatal("partial group dispatched")
	}
	writeFixture(t, s.work, "new.go", "external")
	s.process(binary, false, "--action", "approve", "--token", r.Proposals[1].Token)
	v := s.taskReplay(binary, flags...)
	if v.Completion.Reason != "stale_proposal" || v.Task.ToolDispatches != 0 {
		t.Fatal("stale approved proposal accepted")
	}
	end := s.process(binary, true, "--action", "cancel", "--token", p.Cancel)
	if _, err := os.Stat(filepath.Join(s.work, "other.go")); !errors.Is(err, os.ErrNotExist) || end.Task.ToolResults != 2 || s.requests.Load() != 1 {
		t.Fatal("partial group effect")
	}
}
