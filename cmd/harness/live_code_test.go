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
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/izhl/z-harness/api/ports"
)

func liveScenario(t *testing.T, reply func(int, []ports.Message) string) *scenario {
	s := &scenario{t: t, dir: t.TempDir(), work: t.TempDir()}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Stream   bool
			Messages []ports.Message
			Tools    []any
		}
		if json.NewDecoder(r.Body).Decode(&req) != nil || !req.Stream {
			t.Error("missing SSE")
			return
		}
		io.WriteString(w, reply(int(s.requests.Add(1)), req.Messages))
	}))
	t.Cleanup(server.Close)
	s.endpoint = server.URL + "/chat"
	s.flags = []string{"code", "--stream", "--workspace", s.work, "--dir", s.dir, "--session", "sample", "--endpoint", s.endpoint, "--model", "local"}
	return s
}

// Split each argument string across SSE events, including the closing brace.
func streamCalls(items ...string) string {
	var first, last []string
	for i, item := range items {
		var call struct {
			ID       string
			Function struct{ Name, Arguments string }
		}
		if json.Unmarshal([]byte(item), &call) != nil {
			panic("invalid synthetic call")
		}
		a := call.Function.Arguments
		first = append(first, fmt.Sprintf(`{"index":%d,"id":%q,"type":"function","function":{"name":%q,"arguments":%q}}`, i, call.ID, call.Function.Name, a[:len(a)-1]))
		last = append(last, fmt.Sprintf(`{"index":%d,"function":{"arguments":%q}}`, i, a[len(a)-1:]))
	}
	return "data: " + `{"choices":[{"delta":{"tool_calls":[` + strings.Join(first, ",") + `]}}]}` + "\n\ndata: " + `{"choices":[{"delta":{"tool_calls":[` + strings.Join(last, ",") + `]},"finish_reason":"tool_calls"}]}` + "\n\ndata: [DONE]\n\n"
}

func (p *consoleProcess) review(tool string) string {
	p.t.Helper()
	line := p.until(`"type":"review"`)
	var r struct{ ID, Tool, Token, Blocked string }
	if json.Unmarshal([]byte(line), &r) != nil || r.ID == "" || r.Token != "" || r.Tool != tool || r.Blocked != "" {
		p.t.Fatal("invalid review")
	}
	return r.ID
}

func TestLiveApproval(t *testing.T) {
	binary := buildCLI(t)
	s := liveScenario(t, func(n int, msgs []ports.Message) string {
		switch n {
		case 1:
			return streamCalls(tool("a", "write", createFile), tool("b", "write", strings.Replace(createFile, "new.go", "other.go", 1)))
		case 2:
			if msgs[len(msgs)-1].Content != "adjust" {
				t.Error("lost steering")
			}
			var results []string
			for _, m := range msgs {
				if m.Role == "tool" {
					results = append(results, m.Content)
				}
			}
			if strings.Join(results, "|") != "written; read again for a fresh revision|approval_rejected" {
				t.Error("incorrect tool order or outcomes")
			}
		case 3:
			if msgs[len(msgs)-1].Content != "queued-for-later" {
				t.Error("lost follow-up")
			}
		default:
			t.Error("unexpected dispatch")
		}
		return streamEnd
	})
	p := launchCLI(t, binary, append(s.flags, "--live", "--hook-trace", "--prompt", "start")...)
	first, second := p.review("write"), p.review("write")
	p.send("/steer adjust")
	p.until(`"type":"queued"`)
	p.send("/approve " + first)
	p.send("/follow queued-for-later")
	p.until(`"type":"queued"`)
	p.finish(true)
	if _, err := os.Stat(filepath.Join(s.work, "new.go")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("premature write")
	}
	if err := filepath.WalkDir(s.dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := os.ReadFile(path)
		if bytes.Contains(b, []byte("queued-for-later")) {
			t.Fatal("queued input in cleartext")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	pending := s.do("--action", "pending")
	if len(pending.Proposals) != 2 || pending.Proposals[0].Decision != "approved" || pending.Proposals[1].Decision != "" {
		t.Fatal("lost partial approval")
	}
	firstTrace := p.trace
	p = launchCLI(t, binary, append(s.flags, "--live", "--hook-trace", "--action", "resume")...)
	id := p.review("write")
	p.send("/approve " + second)
	p.until("invalid_command")
	writeFixture(t, s.work, "other.go", "package other")
	p.send("/approve " + id)
	p.until("decision_refused")
	p.send("/reject " + id)
	p.until("tool/dispatch-recorded")
	p.finish(true)
	var start, end, step, send, returned, paired int
	var turn ports.EventSeq
	for _, e := range append(firstTrace, p.trace...) {
		switch e.Stage {
		case ports.HookTurnStart:
			if e.Seq <= turn {
				t.Fatal("repeated turn start")
			}
			start++
			turn = e.Seq
		case ports.HookTurnEnd:
			end++
		case ports.HookStepStart:
			step++
		case ports.HookModelReturn:
			send++
		case ports.HookToolReturn:
			returned++
		case ports.HookResultCommit:
			paired++
		}
		if e.TurnSeq != turn {
			t.Fatal("changed turn across approval or steering")
		}
	}
	if start != 2 || end != 2 || step != 3 || send != 3 || returned != 1 || paired != 2 {
		t.Fatal("live hook counts", start, end, step, send, returned, paired)
	}
	if b, _ := os.ReadFile(filepath.Join(s.work, "new.go")); string(b) != "package p" {
		t.Fatal("missing approved effect")
	}
	if b, _ := os.ReadFile(filepath.Join(s.work, "other.go")); string(b) != "package other" {
		t.Fatal("stale approval")
	}
	var report codeReport
	if json.Unmarshal(p.out.Bytes(), &report) != nil || report.Status != ports.Completed || report.LastSeq == 0 {
		t.Fatal("invalid final report")
	}
	if err := os.Remove(filepath.Join(s.work, "new.go")); err != nil {
		t.Fatal(err)
	}
	b, err := exec.CommandContext(t.Context(), binary, append(s.flags, "--action", "resume", "--after", fmt.Sprint(report.LastSeq))...).Output()
	if err != nil || !bytes.Contains(b, []byte(`"events":[]`)) || s.requests.Load() != 3 {
		t.Fatal("resume repeated output or dispatch", err)
	}
	if _, err := os.Stat(filepath.Join(s.work, "new.go")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("repeated write")
	}
}

func TestLiveFailure(t *testing.T) {
	binary := buildCLI(t)
	for _, mode := range []string{"cancel", "interrupt", "truncated", "expired", "budget"} {
		s := liveScenario(t, func(int, []ports.Message) string {
			frames := streamCalls(tool("a", "write", createFile))
			if mode == "truncated" {
				return strings.Split(frames, "\n\n")[0] + "\n\n"
			}
			return frames
		})
		args := []string{"--live", "--prompt", "create"}
		if mode == "expired" {
			cfg := s.config()
			cfg.HTTP.Stream = true
			cfg.Clock = pastClock{}
			if err := (codeOptions{workspace: s.work, action: "start"}).run(t.Context(), cfg, "sample", "create", io.Discard); err != nil {
				t.Fatal(err)
			}
			args = []string{"--live", "--action", "resume"}
		}
		if mode == "budget" {
			args = append(args, "--byte-upper-bound", "--token-budget", "1")
		}
		p := launchCLI(t, binary, append(s.flags, args...)...)
		if mode == "cancel" || mode == "interrupt" {
			p.review("write")
			if mode == "interrupt" {
				if err := p.cmd.Process.Signal(os.Interrupt); err != nil {
					t.Fatal(err)
				}
			} else {
				p.send("/cancel")
			}
			p.until("canceled")
		}
		p.finish(false)
		var r codeReport
		if json.Unmarshal(p.out.Bytes(), &r) != nil || r.Status != ports.Failed && r.Status != ports.Canceled {
			t.Fatalf("%s: invalid terminal", mode)
		}
		if _, err := os.Stat(filepath.Join(s.work, "new.go")); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("unexpected effect")
		}
		if mode == "budget" && s.requests.Load() != 0 || mode != "budget" && s.requests.Load() != 1 {
			t.Fatalf("%s: wrong request count", mode)
		}
	}
}

func TestLiveRepair(t *testing.T) {
	binary := buildCLI(t)
	for _, cancel := range []bool{true, false} {
		s := liveScenario(t, func(n int, m []ports.Message) string {
			if cancel && n > 1 {
				t.Error("dispatch after cancel")
				return streamEnd
			}
			last := m[len(m)-1].Content
			switch n {
			case 1, 4:
				return streamCalls(tool("suite", "go_test", "{}"))
			case 2:
				if last != "keep the tests" || len(m) < 2 {
					t.Error("lost tool-time instruction")
					return streamEnd
				}
				last = m[len(m)-2].Content
				var r suiteResult
				if json.Unmarshal([]byte(last), &r) != nil || r.Status != "failed" || !strings.Contains(r.Diagnostic, "want 6") {
					t.Error("missing test failure")
				}
				return streamCalls(tool("read", "read", `{"path":"math.go"}`))
			case 3:
				var file snapshot
				if json.Unmarshal([]byte(last), &file) != nil {
					t.Error("missing source")
				}
				return streamCalls(tool("fix", "edit", fmt.Sprintf(`{"path":"math.go","revision":%q,"old":"return n","new":"return n * 2"}`, file.Revision)))
			case 5:
				var r suiteResult
				if json.Unmarshal([]byte(last), &r) != nil || r.Status != "passed" || r.Passed != 2 {
					t.Error("missing retest")
				}
			default:
				t.Error("extra request")
			}
			return streamEnd
		})
		s.flags = append(s.flags, "--go-test")
		writeFixture(t, s.work, "math.go", fixtureSource)
		writeFixture(t, s.work, "math_test.go", fixtureTests)
		p := launchCLI(t, binary, append(s.flags, "--live", "--prompt", "repair")...)
		if runtime.GOOS != "darwin" {
			p.finish(false)
			if s.requests.Load() != 0 {
				t.Fatal("unsupported test dispatched")
			}
			return
		}
		p.send("/approve " + p.review("go_test"))
		p.until("tool/dispatch-recorded")
		if cancel {
			// Wait for the actual group leader, not just its durable dispatch intent.
			group := 0
			until := time.Now().Add(10 * time.Second)
			for time.Now().Before(until) {
				b, e := exec.CommandContext(t.Context(), "/usr/bin/pgrep", "-P", strconv.Itoa(p.cmd.Process.Pid), "-x", "go").Output()
				if e == nil {
					group, _ = strconv.Atoi(strings.TrimSpace(string(b)))
					if group > 0 {
						break
					}
				}
			}
			if group == 0 {
				t.Fatal("test process not observed")
			}
			p.send("/steer stop after test")
			p.until(`"type":"queued"`)
			p.send("/cancel")
			p.until("needs_verification")
			p.finish(false)
			until = time.Now().Add(5 * time.Second)
			for !errors.Is(syscall.Kill(-group, 0), syscall.ESRCH) && time.Now().Before(until) {
				time.Sleep(10 * time.Millisecond)
			}
			if !errors.Is(syscall.Kill(-group, 0), syscall.ESRCH) {
				t.Error("test process group still present")
			}
			v, err := s.invoke(t.Context(), "--action", "resume")
			if !errors.Is(err, ports.ErrUnverified) || len(v.Unverified) != 1 {
				t.Fatal("lost uncertain result", err)
			}
			verified := s.do("--action", "verify", "--token", v.Unverified[0].Reference, "--conclusion", "failed", "--evidence", "local-review")
			if verified.Repair == "passed" || len(verified.Unverified) != 0 || s.requests.Load() != 1 {
				t.Fatal("unexpected verification result")
			}
		} else {
			p.send("/steer keep the tests")
			p.until(`"type":"queued"`)
			p.send("/approve " + p.review("edit"))
			p.send("/approve " + p.review("go_test"))
			p.finish(true)
			var report codeReport
			if json.Unmarshal(p.out.Bytes(), &report) != nil || report.Repair != "passed" || report.Steps != 5 || s.requests.Load() != 5 {
				t.Fatal("missing current test evidence")
			}
			if b, _ := os.ReadFile(filepath.Join(s.work, "math_test.go")); string(b) != fixtureTests {
				t.Fatal("changed tests")
			}
		}
	}
}
