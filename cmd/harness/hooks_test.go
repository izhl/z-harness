//go:build linux || darwin

package main

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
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

func hookCommand(t *testing.T, binary string, args []string, out any) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), binary, args...)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH")}
	if args[0] == "code" {
		cmd.Env = append(cmd.Env, "Z_HARNESS_API_KEY=HIDDEN-key")
	}
	var diag bytes.Buffer
	cmd.Stderr = &diag
	raw, err := cmd.Output()
	if err != nil || bytes.Contains(raw, []byte(`"hook":`)) || json.Unmarshal(raw, out) != nil {
		t.Fatal("unexpected exit or mixed stdout", err)
	}
	return diag.String()
}

func hookReplay(t *testing.T, binary string, s *scenario) ports.ReplayView {
	t.Helper()
	args := []string{"replay", "--session", "sample", "--dir", s.dir}
	var before, after ports.ReplayView
	var all, suffix ports.ProgressPage
	read := func(out any, extra ...string) {
		if hookCommand(t, binary, append(args, extra...), out) != "" {
			t.Fatal("replay ran a diagnostic")
		}
	}
	read(&before)
	read(&all, "--after", "0")
	if len(all.Events) < 2 || all.Status != before.Status || all.LastSeq != before.LastSeq {
		t.Fatal("missing progress")
	}
	cut := len(all.Events) / 2
	read(&suffix, "--after", fmt.Sprint(all.Events[cut-1].Seq))
	read(&after)
	if !reflect.DeepEqual(before, after) || suffix.LastSeq != all.LastSeq || !slices.Equal(suffix.Events, all.Events[cut:]) {
		t.Fatal("history or cursor changed")
	}
	return before
}

func measuredReply(stream bool, body string) string {
	const usage = `"usage":{"prompt_tokens":8,"completion_tokens":3}`
	if stream {
		return strings.Replace(body, "data: [DONE]", `data: {"choices":[],`+usage+"}\n\ndata: [DONE]", 1)
	}
	return strings.TrimSuffix(body, "}") + "," + usage + "}"
}

func TestHookCLI(t *testing.T) {
	binary := buildCLI(t)
	for _, stream := range []bool{false, true} {
		for _, mode := range []string{"text", "read", "approve", "reject", "veto", "cancel"} {
			t.Run(mode+"-stream-"+strconv.FormatBool(stream), func(t *testing.T) {
				marker := "HIDDEN-" + rand.Text()
				// Snapshot revisions include workspace and file identity.
				work := t.TempDir()
				writeFixture(t, work, "a.go", marker)
				off := hookSession(t, binary, mode, marker, work, stream, false)
				if mode == "approve" || mode == "veto" {
					if err := os.Remove(filepath.Join(work, "new.go")); err != nil {
						t.Fatal(err)
					}
				}
				on := hookSession(t, binary, mode, marker, work, stream, true)
				if off.Status != on.Status || off.LastSeq != on.LastSeq || off.ChargedTokens != on.ChargedTokens || mode != "veto" && !reflect.DeepEqual(off.Messages, on.Messages) {
					t.Fatal("trace changed the protocol")
				}
			})
		}
	}
}

func hookSession(t *testing.T, binary, mode, marker, work string, stream, enabled bool) ports.ReplayView {
	t.Helper()
	batch, stop := calls, stopReply
	if stream {
		batch, stop = streamCalls, streamEnd
	}
	call := tool(marker, "write", fmt.Sprintf(`{"path":"new.go","revision":"missing","content":%q}`, marker))
	if mode == "read" {
		call = tool(marker, "read", readA)
	}
	if mode == "text" {
		// A complete call in assistant prose has no authority.
		quoted, _ := json.Marshal(call)
		stop = strings.Replace(stop, `"done"`, string(quoted), 1)
	}
	veto := enabled && mode == "veto"
	s := compactScenario(t, stream, func(w http.ResponseWriter, n int, _ []byte, m []ports.Message) {
		if n == 1 && mode != "text" {
			io.WriteString(w, measuredReply(stream, batch(call)))
			return
		}
		if n == 2 {
			last := m[len(m)-1]
			if last.Role != "tool" || last.ToolCallID != marker {
				t.Error("missing ordered tool result")
			}
		}
		io.WriteString(w, measuredReply(stream, stop))
	})
	s.flags[slices.Index(s.flags, s.work)] = work
	s.work = work
	s.flags = append(s.flags, "--use-env-key")
	if enabled {
		s.flags = append(s.flags, "--hook-trace")
	}
	if veto {
		s.flags = append(s.flags, "--hook-read-only")
	}
	var trace []ports.HookEvent
	run := func(extra ...string) codeReport {
		t.Helper()
		var r codeReport
		diag := hookCommand(t, binary, append(s.flags, extra...), &r)
		if strings.Contains(diag, "HIDDEN") || strings.Contains(diag, s.work) || !enabled && diag != "" {
			t.Fatal("unsafe diagnostics")
		}
		for _, line := range strings.Split(strings.TrimSpace(diag), "\n") {
			if line == "" {
				continue
			}
			var e ports.HookEvent
			if json.Unmarshal([]byte(line), &e) != nil || e.Stage == "" {
				t.Fatal("bad hook JSON")
			}
			trace = append(trace, e)
		}
		return r
	}
	path := filepath.Join(s.work, "new.go")
	checkFiles := func(created bool) {
		t.Helper()
		b, err := os.ReadFile(path)
		if created && (err != nil || string(b) != marker) || !created && !os.IsNotExist(err) {
			t.Fatal("wrong write effect")
		}
		if b, err := os.ReadFile(filepath.Join(s.work, "a.go")); err != nil || string(b) != marker {
			t.Fatal("read target changed")
		}
	}
	r := run("--prompt", marker)
	paused := mode != "read" && mode != "text"
	if paused {
		checkFiles(false)
		if r.Status != ports.Paused || len(r.Proposals) != 1 || r.Cancel == "" || r.ChargedTokens != 11 || s.requests.Load() != 1 {
			t.Fatal("invalid approval pause")
		}
		token := r.Proposals[0].Token
		pending := run("--action", "pending")
		if token == "" || len(pending.Proposals) != 1 || pending.Proposals[0].Token != token || pending.Proposals[0].Decision != "" || pending.Proposals[0].After != marker {
			t.Fatal("lost or changed approval")
		}
		action := "approve"
		if mode == "reject" {
			action = "reject"
		}
		if mode == "cancel" {
			action, token = "cancel", r.Cancel
		}
		if veto {
			// A process without the decision may inspect the pending session but
			// cannot use its ticket to remove the restriction.
			noPolicy := s.flags[: len(s.flags)-1 : len(s.flags)-1]
			if err := exec.CommandContext(t.Context(), binary, append(noPolicy, "--action", "approve", "--token", token)...).Run(); err == nil {
				t.Fatal("policy downgrade")
			}
			checkFiles(false)
		}
		r = run("--action", action, "--token", token)
		s.process(binary, false, "--action", action, "--token", token)
	}
	created := mode == "approve" || mode == "veto" && !enabled
	checkFiles(created)
	v := hookReplay(t, binary, s)
	checkFiles(created)
	want, status := 2, ports.Completed
	if mode == "text" {
		want = 1
	}
	if mode == "cancel" {
		want, status = 1, ports.Canceled
	}
	if int(s.requests.Load()) != want || v.Pending != nil || r.Status != status || v.Status != status || v.ChargedTokens != int64(want*11) || r.ChargedTokens != v.ChargedTokens || v.EstimatedAttempts != 0 || len(v.Unverified) != 0 {
		t.Fatal("dispatch, settlement or terminal mismatch", s.requests.Load(), v.Status, v.ChargedTokens)
	}
	if mode == "text" && (len(r.Messages) != 1 || r.Messages[0].Content != call || len(r.Messages[0].ToolCalls) != 0) {
		t.Fatal("plain text became a tool request")
	}
	if mode != "text" {
		if len(r.Messages) < 2 || r.Messages[1].ToolCallID != marker || !slices.ContainsFunc(v.Messages, func(m ports.Message) bool {
			return m.Role == "tool" && m.ToolCallID == marker && m.Content == r.Messages[1].Content
		}) {
			t.Fatal("missing pair")
		}
		got := r.Messages[1].Content
		if mode == "read" && !strings.Contains(got, marker) || created && !strings.Contains(got, "written") || mode == "reject" && got != "approval_rejected" || veto && got != "denied" || mode == "cancel" && got != "not_dispatched" {
			t.Fatal("incorrect tool result")
		}
	}
	if enabled {
		checkTrace(t, trace, mode, paused, v)
	}
	return v
}

func TestHookStreamCancel(t *testing.T) {
	binary := buildCLI(t)
	for _, enabled := range []bool{false, true} {
		finished := make(chan struct{})
		defer close(finished)
		s := compactScenario(t, true, func(w http.ResponseWriter, n int, _ []byte, m []ports.Message) {
			switch n {
			case 1:
				io.WriteString(w, measuredReply(true, streamCalls(readCall(1))))
			case 2:
				if m[len(m)-1].Role != "tool" {
					t.Error("missing read result")
				}
				io.WriteString(w, "data: "+`{"choices":[{"delta":{"content":"prefix"}}]}`+"\n\n")
				w.(http.Flusher).Flush()
				select {
				case <-t.Context().Done():
				case <-finished:
				}
			default:
				t.Error("dispatch after cancellation")
			}
		})
		writeFixture(t, s.work, "a.go", "package p")
		if enabled {
			s.flags = append(s.flags, "--hook-trace")
		}
		p := launchCLI(t, binary, append(s.flags, "--live", "--prompt", "read")...)
		p.until("prefix")
		p.send("/cancel")
		p.until("canceled")
		p.finish(false)
		v := hookReplay(t, binary, s)
		if v.Status != ports.Canceled || s.requests.Load() != 2 || v.EstimatedAttempts != 1 || v.ChargedTokens <= 11 || len(v.Messages) < 4 || v.Messages[3].Role != "tool" || v.Messages[3].ToolCallID != "r1" {
			t.Fatal("lost settlement or new dispatch after cancel", v.Status, s.requests.Load(), v.EstimatedAttempts, v.ChargedTokens, len(v.Messages))
		}
		if enabled {
			checkTrace(t, p.trace, "read", false, v)
			if p.trace[5].ChargedTokens != 11 || p.trace[5].EstimatedAttempts != 0 {
				t.Fatal("lost first attempt usage")
			}
		} else if len(p.trace) != 0 {
			t.Fatal("trace enabled by default")
		}
	}
}

func checkTrace(t *testing.T, trace []ports.HookEvent, mode string, paused bool, v ports.ReplayView) {
	t.Helper()
	const step = "step.start attempt.start model.before model.return attempt.end "
	expected := "turn.start " + step
	if paused {
		expected += "approval.wait approval.decision "
	}
	switch mode {
	case "read":
		expected += "tool.before tool.return "
	case "approve":
		expected += "approval.resume tool.before tool.return "
	case "reject":
		expected += "tool.blocked approval.resume "
	case "veto":
		expected += "approval.resume tool.before tool.blocked "
	case "cancel":
		expected += "tool.blocked "
	}
	if mode != "text" {
		expected += "result.commit "
	}
	if mode != "text" && mode != "cancel" {
		expected += "step.end " + step
	}
	expected += "step.end turn.end"
	var stages []string
	var prev, call, toolIntent, modelIntent ports.EventSeq
	for _, e := range trace {
		stages = append(stages, string(e.Stage))
		if e.Seq == 0 || e.Seq < prev || e.Seq > v.LastSeq || e.TurnSeq != trace[0].Seq || e.SessionTag != trace[0].SessionTag {
			t.Fatal("invalid event anchor", e.Stage)
		}
		prev = e.Seq
		if e.CallSeq != 0 {
			if call != 0 && call != e.CallSeq || e.CallSeq >= e.Seq {
				t.Fatal("declaration mismatch")
			}
			call = e.CallSeq
		}
		switch e.Stage {
		case ports.HookModelBefore:
			modelIntent = e.Seq
		case ports.HookModelReturn, ports.HookAttemptEnd:
			if e.IntentSeq != modelIntent || modelIntent == 0 {
				t.Fatal("model intent mismatch")
			}
		case ports.HookToolBefore:
			toolIntent = e.Seq
		case ports.HookToolBlocked:
			if mode == "veto" && e.Code != "hook_denied" || mode == "reject" && e.Code != "approval_rejected" {
				t.Fatal("wrong veto cause")
			}
		case ports.HookToolReturn, ports.HookResultCommit:
			if e.CallSeq == 0 || e.IntentSeq != toolIntent {
				t.Fatal("tool intent mismatch")
			}
		case ports.HookTurnEnd:
			if e.Status != v.Status || e.ChargedTokens != v.ChargedTokens {
				t.Fatal("terminal trace mismatch")
			}
		}
	}
	if strings.Join(stages, " ") != expected {
		t.Fatalf("got %v, want %s", stages, expected)
	}
}
