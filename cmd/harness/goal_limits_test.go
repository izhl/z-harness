//go:build linux || darwin

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/izhl/z-harness/api/ports"
)

func TestGoalRoundBudget(t *testing.T) {
	binary := buildCLI(t)
	flags := []string{"--goal", "--require", "read:a", "--require", "read:b"}
	const threshold = 8000
	for _, mode := range []string{"ample", "short", "exact", "cap"} {
		t.Run(mode, func(t *testing.T) {
			s := compactScenario(t, false, func(w http.ResponseWriter, n int, raw []byte, _ []ports.Message) {
				reply := stopReply
				switch n {
				case 1:
					reply = measured(calls(tool("a", "read", `{"path":"a"}`)), false)
				case 2:
					// The request includes elapsed milliseconds. Set usage from the
					// actual wire size so timing cannot move the one-token boundary.
					input := threshold - 16 - 2*(len(raw)+1024) - 5
					reply = strings.Replace(measured(reply, false), `"prompt_tokens":11`, fmt.Sprintf(`"prompt_tokens":%d`, input), 1)
				case 3:
					reply = calls(tool("b", "read", `{"path":"b"}`))
				}
				io.WriteString(w, reply)
			})
			writeFixture(t, s.work, "a", "a")
			writeFixture(t, s.work, "b", "b")
			budget := threshold
			args := []string{"--prompt", "inspect"}
			switch mode {
			case "ample":
				budget = 90000
			case "short":
				budget--
			case "exact":
				args = append(args, "--pause-after-round")
			case "cap":
				s.flags = append(s.flags, "--goal-rounds", "1")
			}
			s.flags = append(s.flags, flags...)
			s.flags = append(s.flags, "--byte-upper-bound", "--token-budget", fmt.Sprint(budget))
			r := s.process(binary, mode == "ample" || mode == "exact", args...)
			v := s.taskReplay(binary, flags...)
			if len(v.TaskHistory) == 0 || !reflect.DeepEqual(v.TaskHistory, r.TaskHistory) || !reflect.DeepEqual(v.Task, r.Task) ||
				!slices.Equal(v.TaskHistory[0].Added, []int{1}) || v.Receipts[v.Task.Turn].Status != ports.Completed {
				t.Fatal("first satisfaction lost or replay differs")
			}
			d := v.TaskHistory[0]
			a := v.Task.Attempts
			if mode == "ample" {
				if s.requests.Load() != 4 || len(a) != 4 || d.Next == "" || len(v.TaskHistory) != 2 || !slices.Equal(v.Task.Goal.Reached, []int{1, 2}) || v.Completion.Status != "completed" {
					t.Fatal("missing second round")
				}
				if a[0].Charged+a[1].Charged+2*a[1].Reserved != threshold {
					t.Fatal("unexpected usage at calibration")
				}
				t.Logf("first=%d second=%d threshold=%d", a[0].Charged, a[1].Reserved, threshold)
				return
			}
			if s.requests.Load() != 2 || len(a) != 2 || v.ChargedTokens+2*a[1].Reserved != threshold || !slices.Equal(v.Task.Goal.Reached, []int{1}) || !slices.Equal(v.Completion.Satisfied, []int{1}) || !slices.Equal(d.Missing, []ports.TaskItem{{Number: 2, Kind: "read"}}) {
				t.Fatal("wrong first round or quote", s.requests.Load(), len(a), v.ChargedTokens, threshold, v.Task.Goal.Reached, v.Completion.Satisfied, d.Missing)
			}
			if mode == "exact" {
				if d.Status != "paused" || d.Next == "" || d.Next != v.PendingGoalRound() || v.Receipts[d.Next].Ack != "accepted" {
					t.Fatal("lost exact boundary")
				}
				s.process(binary, true, "--action", "cancel", "--token", r.Cancel)
			} else {
				reason := "budget_exceeded"
				if mode == "cap" {
					reason = "round_limit"
				}
				if d.Status != "blocked" || d.Reason != reason || r.Completion.Reason != reason || v.Completion.Reason != reason || d.Next != "" || len(v.Inbox) != 0 || v.Task.Feedback != 0 {
					t.Fatal("unexpected continuation or stop", d.Reason)
				}
				if s.process(binary, false, "--action", "resume").LastSeq != v.LastSeq {
					t.Fatal("terminal resume wrote events")
				}
			}
			if s.requests.Load() != 2 {
				t.Fatal("repeated model call")
			}
		})
	}
}

func TestGoalApprovalDeadline(t *testing.T) {
	binary := buildCLI(t)
	s := newScenario(t, proposeWrite)
	cfg := s.config()
	cfg.Clock = pastClock{}
	o := codeOptions{workspace: s.work, action: "start", goal: true, goalTimeout: time.Minute, steps: 24, rounds: 8, roundSteps: 6, requirements: []string{"write:new.go"}}
	var out bytes.Buffer
	var r codeReport
	if err := o.run(t.Context(), cfg, "sample", "create", &out); err == nil || json.Unmarshal(out.Bytes(), &r) != nil || r.Completion.Reason != "deadline" || len(r.Proposals) != 1 {
		t.Fatal("missing expired goal", err)
	}
	flags := []string{"--goal", "--require", "write:new.go"}
	s.flags = append(s.flags, flags...)
	end := s.process(binary, false, "--action", "resume", "--goal-timeout", "1m")
	v := s.taskReplay(binary, flags...)
	if end.Completion.Reason != "deadline" || v.Status != ports.Failed || v.Task.Failure != "deadline" || v.Completion.Reason != "deadline" || v.Pending != nil || s.requests.Load() != 1 || v.Task.ToolDispatches != 0 || v.Task.ToolResults != 1 || len(v.Task.Attempts) != 1 || v.Task.Attempts[0].Outcome != "succeeded" || v.ChargedTokens != r.ChargedTokens {
		t.Fatal("incorrect pause settlement", v.Status, v.Task.Failure)
	}
}
