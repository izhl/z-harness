//go:build linux || darwin

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/izhl/z-harness/api/ports"
)

const readA = `{"path":"a.go"}`

func repeatScenario(t *testing.T, stream bool, reply func(int, []ports.Message) string) *scenario {
	t.Helper()
	s := &scenario{t: t, dir: t.TempDir(), work: t.TempDir()}
	for _, name := range []string{"a.go", "b.go"} {
		if err := os.WriteFile(filepath.Join(s.work, name), []byte("package p\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Stream   bool
			Messages []ports.Message
		}
		if json.NewDecoder(r.Body).Decode(&req) != nil || req.Stream != stream || len(req.Messages) == 0 {
			t.Error("invalid model request")
			return
		}
		io.WriteString(w, reply(int(s.requests.Add(1)), req.Messages))
	}))
	t.Cleanup(server.Close)
	s.endpoint = server.URL + "/chat"
	s.flags = []string{"code", "--session", "sample", "--dir", s.dir, "--workspace", s.work, "--endpoint", s.endpoint, "--model", "local"}
	if stream {
		s.flags = append(s.flags, "--stream")
	}
	return s
}

func (s *scenario) repeatCLI(binary string, ok bool, args ...string) (codeReport, string) {
	s.t.Helper()
	cmd := exec.CommandContext(s.t.Context(), binary, append(s.flags, args...)...)
	var diag bytes.Buffer
	cmd.Stderr = &diag
	out, err := cmd.Output()
	var report codeReport
	if (err == nil) != ok || json.Unmarshal(out, &report) != nil {
		s.t.Fatalf("unexpected CLI exit %v, status %s", err, report.Status)
	}
	return report, diag.String()
}

func notice(t *testing.T, messages []ports.Message) string {
	t.Helper()
	var found string
	for _, m := range messages {
		if !strings.Contains(m.Content, "TOOL_REPEAT") {
			continue
		}
		if m.Role != "system" || found != "" || strings.Count(m.Content, "TOOL_REPEAT") != 1 {
			t.Error("duplicate or misplaced reminder")
		}
		found = m.Content
	}
	return found
}

func readCall(n int) string {
	return tool(fmt.Sprintf("r%d", n), "read", readA)
}

func TestRepeatCLI(t *testing.T) {
	binary := buildCLI(t)
	for _, stream := range []bool{false, true} {
		batch, stop := calls, stopReply
		if stream {
			batch, stop = streamCalls, streamEnd
		}
		for _, enabled := range []bool{false, true} {
			s := repeatScenario(t, stream, func(n int, m []ports.Message) string {
				hint := notice(t, m)
				want := enabled && n == 4
				if (hint != "") != want {
					t.Errorf("stream=%t enabled=%t unexpected reminder at request %d", stream, enabled, n)
				}
				if n > 1 {
					last := m[len(m)-1]
					var file snapshot
					if last.Role != "tool" || last.ToolCallID != fmt.Sprintf("r%d", n-1) || json.Unmarshal([]byte(last.Content), &file) != nil || file.Content != "package p\n" || len(file.Revision) != 64 {
						t.Error("missing paired read result")
					}
				}
				if hint != "" || n >= 5 {
					return stop
				}
				return batch(readCall(n))
			})
			reads := 4
			if enabled {
				s.flags = append(s.flags, "--repeat-reminder")
				reads = 3
			}
			r, diag := s.repeatCLI(binary, true, "--prompt", "inspect")
			if r.Status != ports.Completed || int(s.requests.Load()) != reads+1 || len(r.Messages) != 2*reads+1 || strings.Count(diag, "TOOL_REPEAT") != 4-reads {
				t.Fatalf("stream=%t enabled=%t requests=%d messages=%d status=%s", stream, enabled, s.requests.Load(), len(r.Messages), r.Status)
			}
			for i := 0; i < reads; i++ {
				m, reply := r.Messages[2*i], r.Messages[2*i+1]
				if len(m.ToolCalls) != 1 || m.ToolCalls[0].Name != "read" || reply.Role != "tool" || reply.ToolCallID != m.ToolCalls[0].ID || reply.Content != r.Messages[1].Content {
					t.Fatal("wrong committed call or result")
				}
			}
			t.Logf("stream=%t enabled=%t requests=%d reads=%d status=%s", stream, enabled, s.requests.Load(), reads, r.Status)
		}
	}
}

func expectNotice(t *testing.T, messages []ports.Message, name string, count, threshold int) {
	t.Helper()
	got := notice(t, messages)
	if count == 0 {
		if got != "" {
			t.Error("unexpected reminder")
		}
		return
	}
	want := fmt.Sprintf("TOOL_REPEAT tool=%s count=%d threshold=%d.", name, count, threshold)
	if !strings.HasPrefix(got, want) || !strings.Contains(got, "Identical arguments and results") || !strings.Contains(got, "different approach") ||
		strings.Contains(got, "a.go") || strings.Contains(got, "package") || privateDetail.MatchString(got) {
		t.Errorf("missing or unsafe reminder for %s at %d", name, count)
	}
}

func TestRepeatLimits(t *testing.T) {
	binary := buildCLI(t)
	for _, mode := range []string{"ignore", "batch", "budget"} {
		s := repeatScenario(t, false, func(n int, m []ports.Message) string {
			switch mode {
			case "ignore":
				threshold := map[int]int{4: 3, 6: 5, 9: 8}[n]
				expectNotice(t, m, "read", threshold, threshold)
				return calls(readCall(n))
			case "batch":
				if n == 1 {
					var batch []string
					for i := range 9 {
						batch = append(batch, readCall(i))
					}
					return calls(batch...)
				}
				expectNotice(t, m, "read", 9, 8)
				return stopReply
			default:
				expectNotice(t, m, "", 0, 0)
				return calls(readCall(1), readCall(2), readCall(3))
			}
		})
		s.flags = append(s.flags, "--repeat-reminder")
		requests, reads, hints, status := 25, 25, 3, ports.Failed
		switch mode {
		case "batch":
			requests, reads, hints, status = 2, 9, 1, ports.Completed
		case "budget":
			s.flags = append(s.flags, "--token-budget", "4000", "--byte-upper-bound")
			requests, reads, hints = 1, 3, 0
		}
		r, diag := s.repeatCLI(binary, status == ports.Completed, "--prompt", "inspect")
		results := 0
		for _, m := range r.Messages {
			if m.Role == "tool" {
				results++
				if !comparableObservation("read", m.Content) {
					t.Fatal("unexpected result")
				}
			}
		}
		if r.Status != status || int(s.requests.Load()) != requests || results != reads || strings.Count(diag, "TOOL_REPEAT") != hints ||
			status == ports.Failed && !strings.Contains(diag, ports.ErrLimit.Error()) {
			t.Fatalf("%s requests=%d results=%d hints=%d status=%s", mode, s.requests.Load(), results, strings.Count(diag, "TOOL_REPEAT"), r.Status)
		}
		t.Logf("%s requests=%d reads=%d reminders=%d status=%s", mode, requests, reads, hints, status)
	}
}

func TestRepeatBoundaries(t *testing.T) {
	binary := buildCLI(t)
	for _, mode := range []string{"AABB", "changed", "write", "correction", "unavailable"} {
		target := make(chan string, 1)
		s := repeatScenario(t, false, func(n int, m []ports.Message) string {
			if n == 1 {
				if mode == "unavailable" {
					return calls(tool("a", "read", `{"path":"missing.go"}`), tool("b", "read", `{"path":"missing.go"}`), tool("c", "read", `{"path":"missing.go"}`))
				}
				return calls(readCall(1), readCall(2))
			}
			last := m[len(m)-1].Content
			if mode == "AABB" || mode == "unavailable" {
				expectNotice(t, m, "", 0, 0)
				if mode == "AABB" && n == 2 {
					return calls(tool("b1", "read", `{"path":"b.go"}`), tool("b2", "read", `{"path":"b.go"}`))
				}
				return stopReply
			}
			if n == 2 {
				switch mode {
				case "changed":
					if err := os.WriteFile(<-target, []byte("package changed\n"), 0600); err != nil {
						t.Error(err)
					}
				case "write":
					return calls(tool("write", "write", createFile))
				case "correction":
					return cutBatch(false)
				}
			}
			first := 3
			if mode == "changed" {
				first = 2
			}
			if n == first+3 {
				expectNotice(t, m, "read", 3, 3)
				return stopReply
			}
			expectNotice(t, m, "", 0, 0)
			if mode == "correction" && n == 3 && !strings.Contains(m[0].Content, "complete") {
				t.Error("missing correction advice")
			}
			if mode == "changed" && n == 3 && !strings.Contains(last, "package changed") {
				t.Error("new contents were not read")
			}
			return calls(readCall(n + 1))
		})
		target <- filepath.Join(s.work, "a.go")
		s.flags = append(s.flags, "--repeat-reminder", "--correct-truncated")
		r, diag := s.repeatCLI(binary, true, "--prompt", "inspect")
		if mode == "write" {
			if r.Status != ports.Paused || len(r.Proposals) != 1 || diag != "" {
				t.Fatal("missing write proposal")
			}
			r, diag = s.repeatCLI(binary, true, "--action", "approve", "--token", r.Proposals[0].Token)
			data, err := os.ReadFile(filepath.Join(s.work, "new.go"))
			if err != nil || string(data) != "package p" {
				t.Fatal("write did not commit")
			}
		}
		want := map[string]int32{"AABB": 3, "changed": 5, "write": 6, "correction": 6, "unavailable": 2}[mode]
		hints := 1
		if mode == "AABB" || mode == "unavailable" {
			hints = 0
		}
		if r.Status != ports.Completed || s.requests.Load() != want || strings.Count(diag, "TOOL_REPEAT") != hints {
			t.Fatal(mode, r.Status, s.requests.Load())
		}
		if _, err := os.Stat(filepath.Join(s.work, "discard.go")); !os.IsNotExist(err) {
			t.Fatal("discarded write executed")
		}
	}
}

func TestRepeatCheckRestart(t *testing.T) {
	binary := buildCLI(t)
	for _, action := range []string{"approve", "reject", "cancel"} {
		s := repeatScenario(t, false, func(n int, m []ports.Message) string {
			if n == 1 {
				return calls(readCall(1))
			}
			last := m[len(m)-1].Content
			var file snapshot
			var first string
			for _, msg := range m {
				if msg.ToolCallID == "r1" && msg.Role == "tool" {
					if json.Unmarshal([]byte(msg.Content), &file) != nil {
						t.Error("invalid snapshot")
					}
				}
				if msg.ToolCallID == "check2" && msg.Role == "tool" {
					first = msg.Content
				}
			}
			rev := file.Revision
			if len(rev) != 64 {
				t.Error("missing revision")
				return stopReply
			}
			if n == 5 && action == "reject" {
				if last != "approval_rejected" {
					t.Error("missing rejection")
				}
			} else if n > 2 {
				if !strings.HasPrefix(last, "gofmt -d exit 2\n") || last != first {
					t.Error("expected identical gofmt failures")
				}
			}
			if n == 5 && action == "approve" {
				expectNotice(t, m, "check", 3, 3)
				return stopReply
			}
			expectNotice(t, m, "", 0, 0)
			if n >= 5 {
				return stopReply
			}
			args := fmt.Sprintf(`{"path":"a.go","revision":%q}`, rev)
			if n == 3 {
				args = fmt.Sprintf(`{"revision":%q,"path":"a.go"}`, rev)
			}
			return calls(tool(fmt.Sprintf("check%d", n), "check", args))
		})
		writeFixture(t, s.work, "a.go", "package p\nvar =\n")
		s.flags = append(s.flags, "--repeat-reminder")
		r, diag := s.repeatCLI(binary, true, "--prompt", "inspect")
		var previous string
		for i := range 3 {
			if r.Status != ports.Paused || len(r.Proposals) != 1 || diag != "" || r.Proposals[0].Token == previous || r.Proposals[0].Tool != "check" {
				t.Fatal("missing fresh check approval", action, i)
			}
			token := r.Proposals[0].Token
			enabled := s.flags
			s.flags = enabled[: len(enabled)-1 : len(enabled)-1]
			s.process(binary, false, "--action", "approve", "--token", token)
			s.flags = enabled
			pending, d := s.repeatCLI(binary, true, "--action", "resume")
			if len(pending.Proposals) != 1 || pending.Proposals[0].Token != token || d != "" || s.requests.Load() != int32(i+2) {
				t.Fatal("pending approval changed or dispatched")
			}
			if previous != "" {
				s.process(binary, false, "--action", "approve", "--token", previous)
			}
			previous = token
			verb := "approve"
			if i == 2 {
				verb = action
			}
			if verb == "cancel" {
				token = r.Cancel
			}
			r, diag = s.repeatCLI(binary, true, "--action", verb, "--token", token)
		}
		checks, requests, hints, status := 2, int32(5), 0, ports.Completed
		if action == "approve" {
			checks, hints = 3, 1
		}
		if action == "cancel" {
			requests, status = 4, ports.Canceled
		}
		if r.Status != status || s.requests.Load() != requests || strings.Count(diag, "TOOL_REPEAT") != hints || strings.Contains(diag, "a.go") || privateDetail.MatchString(diag) || strings.Contains(diag, "gofmt") {
			t.Fatal("unexpected final decision", action, r.Status, s.requests.Load())
		}
		_, again := s.repeatCLI(binary, true, "--action", "resume")
		b, err := exec.CommandContext(t.Context(), binary, "replay", "--session", "sample", "--dir", s.dir, "--after", "0").CombinedOutput()
		if err != nil || again != "" || bytes.Contains(b, []byte("TOOL_REPEAT")) || bytes.Count(b, []byte("tool/dispatch-recorded")) != 1+checks || bytes.Count(b, []byte("approval/requested")) != 3 || s.requests.Load() != requests {
			t.Fatal("replay changed evidence", action, err)
		}
		t.Logf("decision=%s requests=%d approvals=3 checks=%d hints=%d status=%s", action, requests, checks, hints, status)
	}
}

func TestRepeatLive(t *testing.T) {
	binary := buildCLI(t)
	for _, steer := range []bool{false, true} {
		s := repeatScenario(t, true, func(n int, m []ports.Message) string {
			switch n {
			case 1:
				// The whole group waits. After rejection, three actual reads
				// follow the rejected write in the declared order.
				return streamCalls(tool("w", "write", createFile), readCall(1), readCall(2), readCall(3))
			case 2:
				if steer {
					if m[len(m)-1].Content != "adjust" {
						t.Error("missing steering")
					}
					expectNotice(t, m, "", 0, 0)
				} else {
					expectNotice(t, m, "read", 3, 3)
				}
			case 3:
				expectNotice(t, m, "", 0, 0)
				if m[len(m)-1].Content != "again" {
					t.Error("missing follow-up")
				}
				return streamCalls(readCall(4), readCall(5))
			case 4:
				expectNotice(t, m, "", 0, 0)
				return streamCalls(readCall(6))
			case 5:
				expectNotice(t, m, "read", 3, 3)
			default:
				t.Error("extra request")
			}
			return streamEnd
		})
		s.flags = append(s.flags, "--repeat-reminder")
		p := launchCLI(t, binary, append(s.flags, "--live", "--prompt", "inspect")...)
		id := p.review("write")
		if steer {
			p.send("/steer adjust")
			p.until(`"type":"queued"`)
		}
		p.send("/follow again")
		p.until(`"type":"queued"`)
		p.send("/reject " + id)
		var notices int
		for line := range p.lines {
			if strings.Contains(line, "WARNING: DATA RACE") || strings.Contains(line, "HIDDEN") {
				t.Fatal("unsafe console output")
			}
			if strings.Contains(line, "TOOL_REPEAT") {
				notices++
				var n repeatNotice
				if json.Unmarshal([]byte(line), &n) != nil || n.Tool != "read" || n.Count != 3 || n.Threshold != 3 || n.Seq == 0 || privateDetail.MatchString(line) {
					t.Fatal("invalid live diagnostic")
				}
			}
		}
		p.finish(true)
		if steer && notices != 1 || !steer && notices != 2 {
			t.Fatal("wrong live diagnostic count", notices)
		}
		if r := s.do("--action", "pending"); r.Status != ports.Completed || s.requests.Load() != 5 {
			t.Fatal("wrong live terminal", r.Status, s.requests.Load())
		}
	}
}

func TestRepeatEligibility(t *testing.T) {
	for _, bad := range []string{"file unavailable or unsafe", "tool_failed", "approval_expired", "canceled or expired", "stale revision or invalid change; read again", "gofmt -d exit 2\nfragment\n[output truncated]", "gofmt -d exit -1\n", `{"revision":"missing","content":""}`} {
		if comparableObservation("read", bad) || comparableObservation("check", bad) {
			t.Fatal("incomplete evidence")
		}
	}
	for _, name := range []string{"edit", "write", "go_test", "poll", "page"} {
		if comparableObservation(name, "gofmt -d exit 0\n") {
			t.Fatal("unexpected tool", name)
		}
	}
	if !comparableObservation("check", "gofmt -d exit 0\n") {
		t.Fatal("valid empty diff")
	}
}

func TestRepeatInFlight(t *testing.T) {
	binary := buildCLI(t)
	received := make(chan struct{})
	s := &scenario{t: t, dir: t.TempDir(), work: t.TempDir()}
	writeFixture(t, s.work, "a.go", "package p\n")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ Messages []ports.Message }
		if json.NewDecoder(r.Body).Decode(&req) != nil {
			t.Error("bad request")
			return
		}
		switch s.requests.Add(1) {
		case 1:
			io.WriteString(w, streamCalls(readCall(1), readCall(2), readCall(3)))
		case 2:
			expectNotice(t, req.Messages, "read", 3, 3)
			io.WriteString(w, "data: "+`{"choices":[{"delta":{"content":"in flight"}}]}`+"\n\n")
			w.(http.Flusher).Flush()
			close(received)
			select {
			case <-r.Context().Done():
			case <-t.Context().Done():
			}
		default:
			t.Error("resent a dispatched request")
		}
	}))
	t.Cleanup(server.Close)
	s.flags = []string{"code", "--stream", "--repeat-reminder", "--workspace", s.work, "--dir", s.dir, "--endpoint", server.URL + "/chat", "--model", "local", "--session", "sample"}
	p := launchCLI(t, binary, append(s.flags, "--live", "--prompt", "inspect")...)
	p.until("TOOL_REPEAT")
	select {
	case <-received:
	case <-time.After(10 * time.Second):
		t.Fatal("request did not reach server")
	}
	// Kill only the synthetic CLI after the server has received its hint.
	if err := p.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	p.finish(false)
	r, diag := s.repeatCLI(binary, true, "--action", "resume")
	if r.Status != ports.Interrupted || s.requests.Load() != 2 || strings.Contains(diag, "TOOL_REPEAT") {
		t.Fatal("unexpected recovery", r.Status, s.requests.Load())
	}
}
