//go:build linux || darwin

package main

import (
	"encoding/json"
	"os/exec"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

func TestTaskScope(t *testing.T) {
	binary := buildCLI(t)
	for _, profile := range []string{"task", "goal"} {
		for _, order := range []string{"blocked_first", "completed_first", "single"} {
			t.Run(profile+"/"+order, func(t *testing.T) {
				firstOK := order != "blocked_first"
				single := order == "single"
				writeStep := 1
				if firstOK {
					writeStep++
				}
				s := liveScenario(t, func(n int, m []ports.Message) string {
					switch {
					case n < writeStep:
						return streamCalls(readCall(1))
					case n == writeStep:
						return streamCalls(tool("w", "write", createFile))
					case n == writeStep+2:
						if m[len(m)-1].Content != "next" {
							t.Error("unexpected task input")
						}
						if !firstOK {
							return streamCalls(readCall(2))
						}
					}
					return streamEnd
				})
				writeFixture(t, s.work, "a.go", "package a")
				flags := []string{"--require", "read:a.go"}
				if profile == "goal" {
					flags = append(flags, "--goal")
				}
				s.flags = append(s.flags, flags...)
				p := launchCLI(t, binary, append(s.flags, "--live", "--prompt", "begin")...)
				id := p.review("write")
				if !single {
					p.send("/follow next")
					p.until(`"type":"queued"`)
				}
				p.send("/approve " + id)
				wantExit := 0
				if firstOK && !single {
					wantExit = 1
				}
				p.finish(wantExit == 0)
				v := s.taskReplay(binary, flags...)
				count := 2
				if single {
					count = 1
				}
				type result struct {
					Number         int `json:"task_number"`
					Status, Reason string
					End            int `json:"history_end"`
				}
				type report struct {
					Completion struct {
						Scope, Status, Reason string
						Number                int      `json:"task_number"`
						First                 result   `json:"first_task"`
						Tasks                 []result `json:"tasks"`
					} `json:"completion"`
				}
				var r report
				if json.Unmarshal(p.out.Bytes(), &r) != nil || p.cmd.ProcessState.ExitCode() != wantExit {
					t.Fatal("invalid live result or exit")
				}
				for key := range v.Receipts {
					if strings.Contains(p.out.String(), string(key)) {
						t.Fatal("control reference exposed")
					}
				}
				c := r.Completion
				first := result{1, "blocked", "follow_up_queued", 1}
				if firstOK {
					first = result{1, "completed", "satisfied", 1}
				}
				last := first
				wantRequests := int32(3)
				if !single {
					last = result{2, "completed", "satisfied", 2}
					wantRequests = 4
					if firstOK {
						last = result{2, "blocked", "no_progress", 2}
						if profile == "task" {
							last.End++
							wantRequests++
						}
					}
				}
				if len(v.TaskHistory) == 0 {
					t.Fatal("missing natural stops")
				}
				t.Logf("exit=%d top=%s/%s first=%s/%s stops=%d scope=%q", wantExit, c.Status, c.Reason, v.TaskHistory[0].Status, v.TaskHistory[0].Reason, len(v.TaskHistory), c.Scope)
				if c.Status != last.Status || c.Reason != last.Reason || len(v.TaskHistory) != last.End || s.requests.Load() != wantRequests ||
					v.TaskHistory[0].Reason != first.Reason || v.TaskHistory[last.End-1].Reason != last.Reason || (len(v.TaskHistory[0].Missing) == 0) != firstOK ||
					(!single && (v.TaskHistory[0].Task == v.Task.ID || (len(v.TaskHistory[1].Missing) == 0) == firstOK)) {
					t.Fatal("wrong task evidence or requests", s.requests.Load())
				}
				if c.Scope != "latest_task" || c.Number != count || len(c.Tasks) != count || c.First != first || c.Tasks[0] != first || c.Tasks[count-1] != last {
					t.Fatal("missing or wrong task scope")
				}
				replayArgs := append([]string{"replay", "--dir", s.dir, "--workspace", s.work, "--session", "sample"}, flags...)
				for index, check := range []struct {
					args []string
					exit int
				}{
					{replayArgs, 0}, {append(replayArgs, "--after", "0"), 0},
					{append(slices.Clip(s.flags), "--action", "pending"), 0}, {append(slices.Clip(s.flags), "--action", "resume"), wantExit},
				} {
					cmd := exec.CommandContext(t.Context(), binary, check.args...)
					b, err := cmd.Output()
					var after report
					if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != check.exit || json.Unmarshal(b, &after) != nil || !reflect.DeepEqual(after, r) || s.requests.Load() != wantRequests {
						t.Fatal("scope changed on restart", index, err)
					}
				}
			})
		}
	}
}

func TestTaskWithoutDecision(t *testing.T) {
	binary := buildCLI(t)
	s := newScenario(t, func(n int, _ []ports.Message) string {
		switch n {
		case 1:
			return strings.Replace(stopReply, `"finish_reason":"stop"`, `"finish_reason":"length"`, 1)
		case 2:
			return calls(readCall(1))
		}
		return stopReply
	})
	writeFixture(t, s.work, "a.go", "package a")
	flags := []string{"--require", "read:a.go"}
	s.flags = append(s.flags, flags...)
	failed := s.process(binary, false, "--prompt", "first")
	if failed.Task == nil || failed.Task.Failure != "output_truncated" || len(failed.TaskHistory) != 0 {
		t.Fatal("wrong initial failure")
	}
	r := s.process(binary, true, "--action", "resume", "--prompt", "again")
	v := s.taskReplay(binary, flags...)
	want := ports.TaskResult{Number: 1, Status: "blocked", Reason: "output_truncated"}
	if r.Completion == nil || r.Completion.TaskNumber != 2 || r.Completion.FirstTask == nil || *r.Completion.FirstTask != want ||
		len(r.Completion.Tasks) != 2 || r.Completion.Tasks[1].Status != "completed" || r.Completion.Tasks[1].HistoryEnd != 1 ||
		!reflect.DeepEqual(v.Completion, *r.Completion) || len(v.TaskHistory) != 1 || s.requests.Load() != 3 {
		t.Fatal("lost task before first natural stop")
	}
}
