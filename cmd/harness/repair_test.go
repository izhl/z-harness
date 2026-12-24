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
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api/ports"
)

const fixtureSource = "package arithmetic\nfunc Twice(n int) int { return n }\n"
const fixtureTests = `package arithmetic
import "testing"
func TestZero(t *testing.T){ if Twice(0)!=0 { t.Fatal("zero") } }
func TestPositive(t *testing.T){ if n:=Twice(3);n!=6 { t.Fatalf("got %d, want 6",n) } }
`

func writeFixture(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
}

func repairScenario(t *testing.T, reply func(int, string, []string) string) *scenario {
	s := &scenario{t: t, dir: t.TempDir(), work: t.TempDir()}
	writeFixture(t, s.work, "math.go", fixtureSource)
	writeFixture(t, s.work, "math_test.go", fixtureTests)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []ports.Message
			Tools    []struct{ Function struct{ Name string } }
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		var names []string
		if notice(t, req.Messages) != "" {
			t.Error("unexpected repeat reminder during repair")
		}
		for _, tool := range req.Tools {
			names = append(names, tool.Function.Name)
		}
		io.WriteString(w, reply(int(s.requests.Add(1)), req.Messages[len(req.Messages)-1].Content, names))
	}))
	t.Cleanup(server.Close)
	s.endpoint = server.URL + "/chat"
	s.flags = []string{"code", "--go-test", "--workspace", s.work, "--dir", s.dir, "--session", "sample", "--endpoint", s.endpoint, "--model", "local"}
	return s
}

func TestRepairCLI(t *testing.T) {
	if runtime.GOOS != "darwin" {
		s := repairScenario(t, func(int, string, []string) string { return stopReply })
		if _, err := s.invoke(t.Context(), "--prompt", "repair"); err == nil || s.requests.Load() != 0 {
			t.Fatal("unsupported platform contacted endpoint")
		}
		return
	}
	binary := filepath.Join(t.TempDir(), "harness")
	if out, err := exec.Command("go", "build", "-mod=readonly", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatal(err, string(out))
	}
	s := repairScenario(t, func(step int, last string, names []string) string {
		switch step {
		case 1, 4, 7:
			if strings.Join(names, ",") != "go_test" {
				t.Errorf("unexpected tools: %v", names)
			}
			return calls(tool("suite", "go_test", "{}"))
		case 2, 5, 8:
			var result suiteResult
			if json.Unmarshal([]byte(last), &result) != nil {
				t.Errorf("missing test result %q", last)
				return stopReply
			}
			t.Logf("model step %d received %s", step, last)
			if step == 8 {
				if len(names) != 0 || result.Status != "passed" || result.Passed != 2 || result.Exit != 0 {
					t.Errorf("final: %+v", result)
				}
				return stopReply
			}
			if strings.Join(names, ",") != "read" || result.Status != "failed" || result.Passed != 1 || result.Exit != 1 || strings.Join(result.Failures, ",") != "TestPositive" || !strings.Contains(result.Diagnostic, "want 6") {
				t.Errorf("missing failure: %+v", result)
			}
			return calls(tool("source", "read", `{"path":"math.go"}`))
		case 3, 6:
			var file snapshot
			if json.Unmarshal([]byte(last), &file) != nil || !strings.Contains(file.Content, "return n") {
				t.Errorf("bad read: %s", last)
			}
			before, after := "return n", "return n * 3"
			if step == 6 {
				before, after = after, "return n * 2"
			}
			return calls(tool("fix", "edit", fmt.Sprintf(`{"path":"math.go","revision":"%s","old":%q,"new":%q}`, file.Revision, before, after)))
		}
		t.Errorf("unexpected model step %d", step)
		return stopReply
	})
	invoke := func(wantOK bool, args ...string) codeReport {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), binary, append(s.flags, args...)...)
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		err := cmd.Run()
		if (err == nil) != wantOK {
			t.Fatalf("%v: %v %s %s", args, err, stderr.String(), stdout.String())
		}
		var r codeReport
		if stdout.Len() > 0 && json.Unmarshal(stdout.Bytes(), &r) != nil {
			t.Fatal(stdout.String())
		}
		return r
	}
	r := invoke(true, "--prompt", "Fix Twice")
	var previous string
	for _, name := range []string{"go_test", "edit", "go_test", "edit", "go_test"} {
		if r.Status != ports.Paused || len(r.Proposals) != 1 {
			t.Fatal(r)
		}
		p := r.Proposals[0]
		if p.Tool != name || p.Blocked != "" || p.Token == "" || len(p.Project) != 64 || len(p.Executor) != 64 || len(p.Files) != 2 {
			t.Fatal(p)
		}
		if name == "go_test" && strings.Join(p.Command, " ") != goCommand || name == "edit" && (p.Before == "" || p.Before == p.After) {
			t.Fatal(p)
		}
		n := s.requests.Load()
		if previous != "" {
			invoke(false, "--action", "approve", "--token", previous)
		}
		pending := invoke(true, "--action", "pending")
		if pending.LastSeq != r.LastSeq || pending.Proposals[0].Token != p.Token || s.requests.Load() != n {
			t.Fatal("pending changed")
		}
		previous = p.Token
		r = invoke(true, "--action", "approve", "--token", p.Token)
	}
	if r.Status != ports.Completed || r.Repair != "passed" || r.Steps != 8 {
		t.Fatal(r)
	}
	if resumed := invoke(true, "--action", "resume"); resumed.Steps != r.Steps || resumed.ChargedTokens != r.ChargedTokens || resumed.Status != ports.Completed {
		t.Fatal("repeated work")
	}
	// Resume can append writer lifecycle events. Compare two read-only
	// projections after the writer has exited.
	r = invoke(true, "--action", "pending")
	out, err := exec.Command(binary, "replay", "--dir", s.dir, "--session", "sample").Output()
	var view ports.ReplayView
	if err != nil || json.Unmarshal(out, &view) != nil || view.LastSeq != r.LastSeq || s.requests.Load() != 8 || invoke(true, "--action", "pending").LastSeq != r.LastSeq {
		t.Fatal("replay", err)
	}
	data, err := os.ReadFile(filepath.Join(s.work, "math_test.go"))
	if err != nil || string(data) != fixtureTests {
		t.Fatal("tests changed")
	}
	writeFixture(t, s.work, "math.go", fixtureSource)
	if r = invoke(false, "--action", "resume"); r.Status != "stopped" || r.Repair != "input_changed" || s.requests.Load() != 8 {
		t.Fatal("stale success", r)
	}
}

func TestRepairStops(t *testing.T) {
	if runtime.GOOS != "darwin" {
		if r := runSuite(t.Context(), project{}, testTimeout); r.Status != "tool_error" || r.Exit != -1 {
			t.Fatal("unsupported test ran", r)
		}
		return
	}
	for _, mode := range []string{"reject", "cancel", "expired", "stale", "early", "budget", "batch", "arguments", "steps", "unknown"} {
		s := repairScenario(t, func(step int, _ string, _ []string) string {
			switch mode {
			case "steps":
				if step > 1 {
					return calls(tool("read", "read", fmt.Sprintf(`{"path":"p%d.go"}`, step)))
				}
			case "early":
				return stopReply
			case "batch":
				return calls(tool("a", "go_test", "{}"), tool("b", "go_test", "{}"))
			case "arguments":
				return calls(tool("a", "go_test", `{"args":"-run TestZero"}`))
			}
			return calls(tool("a", "go_test", "{}"))
		})
		switch mode {
		case "steps":
			for i := 2; i <= repairSteps; i++ {
				writeFixture(t, s.work, fmt.Sprintf("p%d.go", i), "package arithmetic")
			}
			token := s.do("--prompt", "test").Proposals[0].Token
			r, err := s.invoke(t.Context(), "--action", "approve", "--token", token)
			if r.Status != ports.Failed || r.Repair != "step_limit" || s.requests.Load() != repairSteps {
				t.Fatal(r, err)
			}
			continue
		case "expired":
			cfg := s.config()
			cfg.Clock = pastClock{}
			if err := (codeOptions{goTest: true, workspace: s.work, action: "start"}).run(t.Context(), cfg, "sample", "test", io.Discard); err != nil {
				t.Fatal(err)
			}
			p := s.do("--action", "pending").Proposals[0]
			if _, err := s.invoke(t.Context(), "--action", "approve", "--token", p.Token); err == nil {
				t.Fatal("expired approval")
			}
			if r := s.do("--action", "resume"); r.Repair != "approval_expired" {
				t.Fatal(r)
			}
		case "budget":
			r, err := s.invoke(t.Context(), "--prompt", "test", "--token-budget", "1", "--byte-upper-bound")
			if !errors.Is(err, ports.ErrLimit) || r.Repair != "resource_limit" || s.requests.Load() != 0 {
				t.Fatal(err, r)
			}
			continue
		case "early", "batch", "arguments":
			r, err := s.invoke(t.Context(), "--prompt", "test")
			if err == nil || r.Status == ports.Completed || len(r.Proposals) > 0 {
				t.Fatal(mode, err, r)
			}
		default:
			start := s.do("--prompt", "test")
			if len(start.Proposals) != 1 {
				t.Fatal(start)
			}
			token := start.Proposals[0].Token
			switch mode {
			case "unknown":
				s.loseTestResult(t, token)
				r, err := s.invoke(t.Context(), "--action", "resume")
				if !errors.Is(err, ports.ErrUnverified) || len(r.Unverified) != 1 || r.Repair != "unverified" {
					t.Fatal(r, err)
				}
				r = s.do("--action", "verify", "--token", r.Unverified[0].Reference, "--conclusion", "succeeded", "--evidence", "manual-inspection")
				if r.Repair == "passed" || r.Status == ports.Completed || len(r.Unverified) != 0 {
					t.Fatal("manual test success", r)
				}
			case "reject":
				r, _ := s.invoke(t.Context(), "--action", "reject", "--token", token)
				if r.Repair != "approval_rejected" {
					t.Fatal(r)
				}
			case "cancel":
				if r := s.do("--action", "cancel", "--token", start.Cancel); r.Repair != "canceled" {
					t.Fatal(r)
				}
			case "stale":
				writeFixture(t, s.work, "math_test.go", fixtureTests+"\n")
				if _, err := s.invoke(t.Context(), "--action", "approve", "--token", token); err == nil {
					t.Fatal("stale test")
				}
				if r := s.do("--action", "pending"); r.Repair != "input_changed" || r.Proposals[0].Blocked == "" {
					t.Fatal(r)
				}
			}
		}
		if s.requests.Load() != 1 {
			t.Fatalf("%s sent %d requests", mode, s.requests.Load())
		}
	}
}

// Simulate losing the tool result between dispatch and the outcome record.
func (s *scenario) loseTestResult(t *testing.T, token string) {
	w, err := openWorkspace(s.work, s.dir)
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	cfg := s.config()
	w.configure(&cfg, "sample")
	if err = w.enableRepair(&cfg, "sample"); err != nil {
		t.Fatal(err)
	}
	cfg.Tools[0].Execute = func(context.Context, json.RawMessage) (string, error) { return "", io.ErrUnexpectedEOF }
	var approved ports.ControlCommand
	cfg.AuthorizeControl = func(_ context.Context, c ports.ControlCommand) error {
		if c != approved {
			return ports.ErrDenied
		}
		return nil
	}
	rt, err := core.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close(context.Background())
	w.repair.history = func(ctx context.Context) (ports.ReplayView, error) { return rt.Replay(ctx, "local", "sample") }
	v, err := w.repair.history(t.Context())
	if err != nil || v.Pending == nil {
		t.Fatal("missing test", err)
	}
	w.deadline = v.Pending.Deadline
	approved, err = (codeOptions{action: "approve", token: token}).control(v, w.report(v))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = rt.SubmitControl(t.Context(), approved); !errors.Is(err, ports.ErrUnverified) {
		t.Fatal(err)
	}
}
