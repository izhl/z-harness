//go:build linux || darwin

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

func cutBatch(stream bool) string {
	first := tool("discard", "write", strings.Replace(createFile, "new.go", "discard.go", 1))
	tail := `{"index":1,"function":{"arguments":"{\"HIDDEN\":"}}`
	const usage = `"usage":{"prompt_tokens":9,"completion_tokens":4}`
	if !stream {
		return `{"choices":[{"message":{"tool_calls":[` + first + "," + tail + `]},"finish_reason":"length"}],` + usage + "}"
	}
	return "data: " + `{"choices":[{"delta":{"tool_calls":[{"index":0,` + first[1:] + `,` + tail + `]}}]}` + "\n\ndata: " + `{"choices":[{"delta":{},"finish_reason":"length"}]}` + "\n\ndata: " + `{"choices":[],` + usage + "}\n\ndata: [DONE]\n\n"
}

func (s *scenario) process(binary string, ok bool, args ...string) codeReport {
	s.t.Helper()
	report, _ := s.processTrace(binary, ok, args...)
	return report
}

func (s *scenario) processTrace(binary string, ok bool, args ...string) (codeReport, string) {
	s.t.Helper()
	var out, stderr bytes.Buffer
	cmd := exec.CommandContext(s.t.Context(), binary, append(s.flags, args...)...)
	cmd.Stdout, cmd.Stderr = &out, &stderr
	err := cmd.Run()
	var report codeReport
	if (err == nil) != ok || out.Len() > 0 && json.Unmarshal(out.Bytes(), &report) != nil ||
		strings.Contains(out.String()+stderr.String(), "HIDDEN") {
		s.t.Fatalf("unexpected CLI result %v, status %s", err, report.Status)
	}
	return report, stderr.String()
}

func TestCorrectionCLI(t *testing.T) {
	binary := buildCLI(t)
	for _, stream := range []bool{false, true} {
		s := &scenario{t: t, dir: t.TempDir(), work: t.TempDir()}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body)
			var req struct {
				Stream   bool
				Messages []ports.Message
			}
			if err != nil || json.Unmarshal(body, &req) != nil || req.Stream != stream || len(req.Messages) == 0 ||
				bytes.Contains(body, []byte("HIDDEN")) || bytes.Contains(body, []byte("discard.go")) {
				t.Error("invalid request or leaked arguments")
				return
			}
			switch s.requests.Add(1) {
			case 1:
				io.WriteString(w, cutBatch(stream))
			case 2:
				if !strings.Contains(req.Messages[0].Content, "complete") || !strings.Contains(req.Messages[0].Content, `"used_tokens":13`) {
					t.Error("missing correction feedback or usage")
				}
				fresh := tool("fresh", "write", createFile)
				if stream {
					io.WriteString(w, streamCalls(fresh))
				} else {
					io.WriteString(w, calls(fresh))
				}
			case 3:
				if bytes.Count(body, []byte("written; read again")) != 1 {
					t.Error("expected one write result")
				}
				if stream {
					io.WriteString(w, streamEnd)
				} else {
					io.WriteString(w, stopReply)
				}
			default:
				t.Error("repeated model request")
			}
		}))
		t.Cleanup(server.Close)
		s.flags = []string{"code", "--session", "sample", "--workspace", s.work, "--dir", s.dir, "--endpoint", server.URL + "/chat", "--model", "local"}
		if stream {
			s.flags = append(s.flags, "--stream")
		}
		off := s.flags[:len(s.flags):len(s.flags)]
		s.flags = append(s.flags, "--correct-truncated")
		r := s.process(binary, true, "--prompt", "create")
		if r.Status != ports.Paused || len(r.Proposals) != 1 || r.Proposals[0].CallID != "fresh" ||
			r.EstimatedAttempts != 1 || r.ChargedTokens <= 13 || s.requests.Load() != 2 {
			t.Fatalf("unexpected pause %s after %d requests", r.Status, s.requests.Load())
		}
		if files, err := os.ReadDir(s.work); err != nil || len(files) != 0 {
			t.Fatal("premature effect")
		}
		token := r.Proposals[0].Token
		enabled := s.flags
		s.flags = off
		s.process(binary, false, "--action", "approve", "--token", token)
		s.flags = enabled
		paused := s.process(binary, true, "--action", "resume")
		if len(paused.Proposals) != 1 || paused.Proposals[0].Token != token || s.requests.Load() != 2 {
			t.Fatal("changed proposal")
		}
		done := s.process(binary, true, "--action", "approve", "--token", token)
		file := filepath.Join(s.work, "new.go")
		if b, err := os.ReadFile(file); err != nil || string(b) != "package p" || done.Status != ports.Completed || done.EstimatedAttempts != 2 {
			t.Fatal("missing approved write or charge")
		}
		if err := os.Remove(file); err != nil {
			t.Fatal(err)
		}
		s.process(binary, true, "--action", "resume")
		b, err := exec.CommandContext(t.Context(), binary, "replay", "--session", "sample", "--dir", s.dir, "--after", "0").Output()
		if err != nil || bytes.Count(b, []byte("tool/dispatch-recorded")) != 1 || bytes.Count(b, []byte("approval/requested")) != 1 || s.requests.Load() != 3 {
			t.Fatal("wrong replay, approval or dispatch count", err)
		}
		if files, err := os.ReadDir(s.work); err != nil || len(files) != 0 {
			t.Fatal("replayed effect")
		}
		t.Logf("stream=%t requests=3 approvals=1 writes=1 first charge=13 total=%d", stream, done.ChargedTokens)
	}
}

func TestCorrectionStops(t *testing.T) {
	for _, mode := range []string{"disabled", "repeat", "budget", "invalid", "refusal", "text", "complete", "broken", "reject", "after_approval"} {
		var s *scenario
		reply := func(n int, _ []ports.Message) string {
			body := cutBatch(false)
			switch mode {
			case "budget":
				return strings.Replace(body, `"completion_tokens":4`, `"completion_tokens":900`, 1)
			case "invalid":
				return strings.Replace(body, `"length"`, `"tool_calls"`, 1)
			case "refusal":
				return strings.Replace(body, `"message":{`, `"message":{"refusal":"no",`, 1)
			case "text":
				return strings.Replace(stopReply, `"stop"`, `"length"`, 1)
			case "complete":
				return strings.Replace(calls(tool("a", "write", createFile)), `"finish_reason":"tool_calls"`, `"finish_reason":"length"`, 1)
			case "broken":
				return strings.TrimSuffix(cutBatch(true), "data: [DONE]\n\n")
			case "reject", "after_approval":
				if n == 2 {
					return calls(tool("write", "write", createFile))
				}
				if n == 3 && mode == "reject" {
					return stopReply
				}
			}
			return body
		}
		if mode == "broken" {
			s = liveScenario(t, reply)
		} else {
			s = newScenario(t, reply)
		}
		if mode != "disabled" {
			s.flags = append(s.flags, "--correct-truncated")
		}
		if mode == "budget" {
			s.flags = append(s.flags, "--token-budget", "3200", "--byte-upper-bound")
		}
		r, err := s.invoke(t.Context(), "--prompt", "create")
		want := int32(1)
		switch mode {
		case "repeat":
			want = 2
			if !errors.Is(err, ports.ErrToolArgsTruncated) || r.ChargedTokens != 26 {
				t.Fatal("wrong repeated charge", err)
			}
		case "budget":
			if !errors.Is(err, ports.ErrLimit) || r.ChargedTokens != 909 {
				t.Fatal("wrong budget rejection", err, r.ChargedTokens)
			}
		case "reject", "after_approval":
			if err != nil || len(r.Proposals) != 1 {
				t.Fatal("missing review", err)
			}
			want = 3
			r, err = s.invoke(t.Context(), "--action", "reject", "--token", r.Proposals[0].Token)
		}
		if (err == nil) != (mode == "reject") || s.requests.Load() != want || len(r.Proposals) > 0 || mode != "reject" && r.Status != ports.Failed {
			t.Fatalf("%s: status=%s requests=%d err=%v", mode, r.Status, s.requests.Load(), err)
		}
		if files, err := os.ReadDir(s.work); err != nil || len(files) != 0 {
			t.Fatal("unexpected effect")
		}
	}
}

func TestCorrectionRepair(t *testing.T) {
	correctionRepair(t, false)
}

func TestCompactRepair(t *testing.T) {
	correctionRepair(t, true)
}

func correctionRepair(t *testing.T, compact bool) {
	t.Helper()
	s := repairScenario(t, func(n int, last string, names []string) string {
		switch n {
		case 1, 5:
			return calls(tool("test", "go_test", "{}"))
		case 2:
			if !strings.Contains(last, "TestPositive") {
				t.Error("missing failing evidence")
			}
			return calls(tool("source", "read", `{"path":"math.go"}`))
		case 3:
			return `{"choices":[{"message":{"tool_calls":[{"function":{"arguments":"{"}}]},"finish_reason":"length"}]}`
		case 4:
			var file snapshot
			if json.Unmarshal([]byte(last), &file) != nil || strings.Join(names, ",") != "read,edit" {
				t.Error("lost revision or tools")
			}
			return calls(tool("fix", "edit", fmt.Sprintf(`{"path":"math.go","revision":%q,"old":"return n","new":"return n * 2"}`, file.Revision)))
		case 6:
			var report suiteResult
			if json.Unmarshal([]byte(last), &report) != nil || report.Status != "passed" || report.Passed != 2 || len(names) != 0 {
				t.Error("missing retest evidence")
			}
		default:
			t.Error("extra request")
		}
		return stopReply
	})
	s.flags = append(s.flags, "--correct-truncated", "--repeat-reminder")
	if compact {
		writeFixture(t, s.work, "math.go", fixtureSource+strings.Repeat("// local background\n", 200))
		s.flags = append(s.flags, "--auto-compact", "--context-tokens", "2048", "--hook-trace")
	}
	binary := buildCLI(t)
	if runtime.GOOS != "darwin" {
		s.process(binary, false, "--prompt", "repair")
		if s.requests.Load() != 0 {
			t.Fatal("unsupported executor contacted endpoint")
		}
		return
	}
	var trace strings.Builder
	run := func(args ...string) codeReport {
		r, diag := s.processTrace(binary, true, args...)
		trace.WriteString(diag)
		return r
	}
	r := run("--prompt", "repair")
	for _, name := range []string{"go_test", "edit", "go_test"} {
		if len(r.Proposals) != 1 || r.Proposals[0].Tool != name {
			t.Fatal("expected proposal", name, r.Status, r.Repair)
		}
		r = run("--action", "approve", "--token", r.Proposals[0].Token)
	}
	if compact {
		diag := trace.String()
		for stage, count := range map[string]int{"turn.start": 1, "model.return": 6, "approval.resume": 3, "tool.return": 4, "result.commit": 4, "turn.end": 1} {
			if strings.Count(diag, `"hook":"`+stage+`"`) != count {
				t.Fatal("unexpected repair hook count", stage)
			}
		}
	}
	if r.Status != ports.Completed || r.Repair != "passed" || r.Steps != 6 || s.requests.Load() != 6 {
		t.Fatal("wrong terminal", r.Status, r.Repair, r.Steps)
	}
	if compact && (r.Compact == nil || len(r.Compact.Groups) != 1 || r.Compact.WireBytes >= r.Compact.BeforeBytes) {
		t.Fatal("repair did not compact an old read")
	}
}

func TestCorrectionLive(t *testing.T) {
	binary := buildCLI(t)
	for _, mode := range []string{"cancel", "interrupt", "steer", "follow"} {
		s := liveScenario(t, func(n int, m []ports.Message) string {
			switch n {
			case 1:
				return "data: " + `{"choices":[{"delta":{"content":"visible prefix"}}]}` + "\n\n" + cutBatch(true)
			case 2:
				for _, msg := range m {
					if strings.Contains(msg.Content, "visible prefix") {
						t.Error("discarded prefix reached model")
					}
				}
				return streamCalls(tool("clean", "write", createFile))
			case 3:
				if m[len(m)-1].Content != "adjust" {
					t.Error("missing steering")
				}
				if mode == "steer" {
					return cutBatch(true)
				}
			case 4:
				if m[len(m)-1].Content != "next" {
					t.Error("missing follow-up")
				}
				return cutBatch(true)
			case 5:
				if !strings.Contains(m[0].Content, "complete") {
					t.Error("missing new turn allowance")
				}
			default:
				t.Error("extra dispatch")
			}
			return streamEnd
		})
		s.flags = append(s.flags, "--correct-truncated")
		p := launchCLI(t, binary, append(s.flags, "--live", "--prompt", "create")...)
		p.until("visible prefix")
		p.until("correct-truncated/v1")
		id := p.review("write")
		want, status := int32(2), ports.Canceled
		switch mode {
		case "interrupt":
			if err := p.cmd.Process.Signal(os.Interrupt); err != nil {
				t.Fatal(err)
			}
		case "cancel":
			p.send("/cancel")
		default:
			p.send("/steer adjust")
			p.until(`"type":"queued"`)
			if mode == "follow" {
				p.send("/follow next")
				p.until(`"type":"queued"`)
				want, status = 5, ports.Completed
			} else {
				want, status = 3, ports.Failed
			}
			p.send("/reject " + id)
			if mode == "steer" {
				p.until("TOOL_ARGS_TRUNCATED")
			}
		}
		if mode == "cancel" || mode == "interrupt" {
			p.until("canceled")
		}
		p.finish(mode == "follow")
		r := s.do("--action", "pending")
		if s.requests.Load() != want || r.Status != status {
			t.Fatalf("%s: requests=%d status=%s", mode, s.requests.Load(), r.Status)
		}
		if files, err := os.ReadDir(s.work); err != nil || len(files) != 0 {
			t.Fatal("unexpected write")
		}
	}
}

// Kill only the test's own CLI process while a correction is on the wire.
// Pending steering must not turn an uncertain dispatch into a resend.
func TestCorrectionInFlight(t *testing.T) {
	binary := buildCLI(t)
	for _, crash := range []bool{false, true} {
		s := &scenario{t: t, dir: t.TempDir(), work: t.TempDir()}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.Copy(io.Discard, r.Body)
			n := s.requests.Add(1)
			if crash && n == 1 {
				io.WriteString(w, cutBatch(true))
				return
			}
			if !crash && n != 1 || crash && n != 2 {
				t.Error("unexpected resend")
				return
			}
			io.WriteString(w, "data: "+`{"choices":[{"delta":{"content":"in flight"}}]}`+"\n\n")
			if !crash {
				io.WriteString(w, strings.TrimSuffix(cutBatch(true), "data: [DONE]\n\n"))
			}
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
			case <-t.Context().Done():
			}
		}))
		t.Cleanup(server.Close)
		s.flags = []string{"code", "--correct-truncated", "--stream", "--session", "sample", "--workspace", s.work, "--dir", s.dir, "--endpoint", server.URL + "/chat", "--model", "local"}
		p := launchCLI(t, binary, append(s.flags, "--live", "--prompt", "create")...)
		p.until("in flight")
		want, n := ports.Canceled, int32(1)
		if crash {
			p.send("/steer adjust")
			p.until(`"type":"queued"`)
			if err := p.cmd.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			want, n = ports.Interrupted, 2
		} else {
			p.send("/cancel")
			p.until("canceled")
		}
		p.finish(false)
		r := s.process(binary, true, "--action", "resume")
		if r.Status != want || len(r.Proposals) != 0 || r.EstimatedAttempts != 1 || s.requests.Load() != n {
			t.Fatal("incorrect recovery", r.Status, r.EstimatedAttempts, s.requests.Load())
		}
	}
}
