//go:build linux || darwin

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

type scenario struct {
	t         *testing.T
	dir, work string
	endpoint  string
	flags     []string
	requests  atomic.Int32
}

func newScenario(t *testing.T, reply func(int, []ports.Message) string) *scenario {
	s := &scenario{t: t, dir: t.TempDir(), work: t.TempDir()}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Messages []struct {
				Role, Content string
				ID            string `json:"tool_call_id"`
			}
			Tools []any
		}
		if json.NewDecoder(r.Body).Decode(&request) != nil || len(request.Tools) != 4 {
			t.Error("missing coding tools")
			return
		}
		var messages []ports.Message
		for _, m := range request.Messages {
			if m.Role == "tool" {
				messages = append(messages, ports.Message{ToolCallID: m.ID, Content: m.Content})
			}
		}
		io.WriteString(w, reply(int(s.requests.Add(1)), messages))
	}))
	t.Cleanup(server.Close)
	s.endpoint = server.URL + "/chat"
	s.flags = []string{"code", "--dir", s.dir, "--workspace", s.work, "--session", "sample", "--endpoint", s.endpoint, "--model", "local"}
	return s
}

func (s *scenario) invoke(ctx context.Context, args ...string) (codeReport, error) {
	var b bytes.Buffer
	err := run(ctx, append(append([]string{}, s.flags...), args...), nil, &b)
	var result codeReport
	if b.Len() > 0 && json.Unmarshal(b.Bytes(), &result) != nil {
		s.t.Errorf("bad output %q", b.String())
	}
	return result, err
}

func (s *scenario) do(args ...string) codeReport {
	s.t.Helper()
	result, err := s.invoke(s.t.Context(), args...)
	if err != nil {
		s.t.Fatal(args, err)
	}
	return result
}

func (s *scenario) config() api.Options {
	return api.Options{TenantID: "local", Subject: "local", DataDir: filepath.Join(s.dir, "data"), KeyDir: filepath.Join(s.dir, "keys"),
		HTTP: &ports.HTTPOptions{Endpoint: s.endpoint, Model: "local"}}
}

func tool(id, name, args string) string {
	b, _ := json.Marshal(args)
	return fmt.Sprintf(`{"id":"%s","type":"function","function":{"name":"%s","arguments":%s}}`, id, name, b)
}

func calls(c ...string) string {
	return `{"choices":[{"message":{"role":"assistant","tool_calls":[` + strings.Join(c, ",") + `]},"finish_reason":"tool_calls"}]}`
}

const stopReply = `{"choices":[{"message":{"role":"assistant","content":"done"},"finish_reason":"stop"}]}`
const createFile = `{"path":"new.go","revision":"missing","content":"package p"}`

func TestCodeSession(t *testing.T) {
	const read = `{"path":"a.go"}`
	s := newScenario(t, func(step int, m []ports.Message) string {
		switch step {
		case 1:
			return calls(tool("first", "read", read))
		case 2, 4:
			var r struct{ Revision string }
			if len(m) == 0 || json.Unmarshal([]byte(m[len(m)-1].Content), &r) != nil || r.Revision == "" {
				t.Error("missing revision")
				return stopReply
			}
			if step == 4 {
				return calls(tool("fmt", "check", fmt.Sprintf(`{"path":"a.go","revision":"%s"}`, r.Revision)))
			}
			return calls(tool("change", "edit", fmt.Sprintf(`{"path":"a.go","revision":"%s","old":"x","new":"y"}`, r.Revision)), tool("create", "write", createFile))
		case 3:
			if len(m) != 3 || m[1].ToolCallID != "change" || m[2].ToolCallID != "create" || m[2].Content != "approval_rejected" {
				t.Errorf("unordered results %+v", m)
			}
			return calls(tool("second", "read", read))
		case 5:
			if len(m) != 5 || !strings.Contains(m[4].Content, "+var y = 1") {
				t.Errorf("no gofmt diff %+v", m)
			}
		default:
			t.Error("extra model request")
		}
		return stopReply
	})
	path := filepath.Join(s.work, "a.go")
	const before = "package p\nvar x=1\n"
	if err := os.WriteFile(path, []byte(before), 0600); err != nil {
		t.Fatal(err)
	}
	start := s.do("--prompt", "edit and check")
	if start.Status != ports.Paused || len(start.Proposals) != 2 || start.Proposals[0].Before != before || start.Proposals[0].After != "package p\nvar y=1\n" {
		t.Fatal(start)
	}
	pending := s.do("--action", "pending")
	token := pending.Proposals[0].Token
	if _, err := s.invoke(t.Context(), "--action", "approve"); err == nil {
		t.Fatal("missing token")
	}
	s.do("--action", "approve", "--token", token)
	if data, _ := os.ReadFile(path); string(data) != before {
		t.Fatal("partial batch ran")
	}
	if _, err := s.invoke(t.Context(), "--action", "approve", "--token", token); err == nil {
		t.Fatal("duplicate approval")
	}
	check := s.do("--action", "reject", "--token", pending.Proposals[1].Token)
	if len(check.Proposals) != 1 || len(check.Proposals[0].Command) != 2 || check.Proposals[0].Command[1] != "-d" {
		t.Fatal(check)
	}
	if _, err := s.invoke(t.Context(), "--action", "approve", "--token", token); err == nil {
		t.Fatal("an edit decision cannot authorize a check")
	}
	if _, err := os.Stat(filepath.Join(s.work, "new.go")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("rejected write")
	}
	final := s.do("--action", "approve", "--token", check.Proposals[0].Token)
	if final.Status != ports.Completed || s.do("--action", "resume").Status != ports.Completed || s.requests.Load() != 5 {
		t.Fatal(final)
	}
	if data, _ := os.ReadFile(path); string(data) != "package p\nvar y=1\n" {
		t.Fatal("unexpected contents")
	}
}

func proposeWrite(step int, _ []ports.Message) string {
	if step == 1 {
		return calls(tool("one", "write", createFile))
	}
	return stopReply
}

func TestCodeConcurrentApproval(t *testing.T) {
	s := newScenario(t, proposeWrite)
	r := s.do("--prompt", "create")
	token := r.Proposals[0].Token
	if _, err := s.invoke(t.Context(), "--workspace", t.TempDir(), "--action", "approve", "--token", token); err == nil {
		t.Fatal("workspace drift")
	}
	ch := make(chan error, 2)
	for range 2 {
		go func() { _, err := s.invoke(t.Context(), "--action", "approve", "--token", token); ch <- err }()
	}
	a, b := <-ch, <-ch
	if (a == nil) == (b == nil) {
		t.Fatalf("expected one approval: %v / %v", a, b)
	}
	path := filepath.Join(s.work, "new.go")
	if data, _ := os.ReadFile(path); string(data) != "package p" {
		t.Fatal("missing write")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if s.do("--action", "resume").Status != ports.Completed || s.requests.Load() != 2 {
		t.Fatal("resubmitted request")
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("write repeated")
	}
}

func TestCodeChangedAndCanceled(t *testing.T) {
	s := newScenario(t, proposeWrite)
	p := s.do("--prompt", "create")
	path := filepath.Join(s.work, "new.go")
	if err := os.WriteFile(path, []byte("other"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := s.invoke(t.Context(), "--action", "approve", "--token", p.Proposals[0].Token); err == nil {
		t.Fatal("target appeared")
	}
	if r := s.do("--action", "resume"); r.Proposals[0].Blocked == "" {
		t.Fatal("stale preview")
	}
	if r := s.do("--action", "cancel", "--token", p.Cancel); r.Status != ports.Canceled {
		t.Fatal(r)
	}
	if _, err := s.invoke(t.Context(), "--action", "approve", "--token", p.Proposals[0].Token); err == nil {
		t.Fatal("approved after cancel")
	}
	if data, _ := os.ReadFile(path); string(data) != "other" || s.requests.Load() != 1 {
		t.Fatal("unexpected side effect")
	}
}

func TestCodeStalePartialApproval(t *testing.T) {
	s := newScenario(t, func(step int, m []ports.Message) string {
		switch step {
		case 1:
			return calls(tool("r", "read", `{"path":"a"}`))
		case 2:
			var snap snapshot
			if len(m) != 1 || json.Unmarshal([]byte(m[0].Content), &snap) != nil {
				t.Error("read")
				return stopReply
			}
			return calls(tool("change", "edit", fmt.Sprintf(`{"path":"a","revision":"%s","old":"x","new":"y"}`, snap.Revision)), tool("create", "write", createFile))
		case 3:
			if len(m) != 3 || !strings.Contains(m[1].Content, "stale") {
				t.Error("stale edit not reported")
			}
		}
		return stopReply
	})
	path := filepath.Join(s.work, "a")
	if err := os.WriteFile(path, []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	p := s.do("--prompt", "edit").Proposals
	s.do("--action", "approve", "--token", p[0].Token)
	if err := os.WriteFile(path, []byte("x changed"), 0600); err != nil {
		t.Fatal(err)
	}
	s.do("--action", "reject", "--token", p[1].Token)
	if data, _ := os.ReadFile(path); string(data) != "x changed" {
		t.Fatal("stale edit applied")
	}
}

func TestCodeSessionTokens(t *testing.T) {
	s := newScenario(t, func(_ int, _ []ports.Message) string {
		return calls(tool("one", "write", createFile), tool("two", "write", strings.Replace(createFile, "new.go", "other.go", 1)))
	})
	first := s.do("--prompt", "create both")
	s.flags = append(s.flags, "--session", "other")
	second := s.do("--prompt", "create both")
	if _, err := s.invoke(t.Context(), "--action", "approve", "--token", first.Proposals[1].Token); !errors.Is(err, ports.ErrInvalidCommand) {
		t.Fatal("cross-session approval", err)
	}
	partial := s.do("--action", "approve", "--token", second.Proposals[1].Token)
	if partial.Status != ports.Paused || partial.Proposals[1].Token != "" || partial.Proposals[0].Token != second.Proposals[0].Token {
		t.Fatal("wrong proposal consumed", partial)
	}
	if r := s.do("--action", "cancel", "--token", second.Cancel); r.Status != ports.Canceled || s.requests.Load() != 2 {
		t.Fatal(r)
	}
	if entries, err := os.ReadDir(s.work); err != nil || len(entries) != 0 {
		t.Fatal("canceled batch had side effects", entries, err)
	}
}

type dispatchCounter struct{ count atomic.Int32 }

func (d *dispatchCounter) Observe(e ports.Observation) {
	if e.Type == "tool/dispatch-recorded" {
		d.count.Add(1)
	}
}

func TestCodeTruncated(t *testing.T) {
	for _, finish := range []string{"length", "tool_calls"} {
		s := newScenario(t, func(int, []ports.Message) string {
			batch := calls(tool("first", "read", `{"path":"a"}`), tool("write", "write", createFile), tool("last", "write", `{"path":`))
			return strings.Replace(batch, `"finish_reason":"tool_calls"`, `"finish_reason":"`+finish+`"`, 1)
		})
		var dispatched dispatchCounter
		cfg := s.config()
		cfg.Observer = &dispatched
		var out bytes.Buffer
		err := (codeOptions{workspace: s.work, action: "start"}).run(t.Context(), cfg, "sample", "create", &out)
		var r codeReport
		if json.Unmarshal(out.Bytes(), &r) != nil || err == nil || len(r.Proposals) > 0 || len(r.Messages) != 0 || r.Status != ports.Failed {
			t.Fatal(err, r)
		}
		if s.requests.Load() != 1 || dispatched.count.Load() != 0 || finish == "length" && !errors.Is(err, ports.ErrToolArgsTruncated) {
			t.Fatal("invalid batch", finish, err, dispatched.count.Load())
		}
		if _, err := os.Stat(filepath.Join(s.work, "new.go")); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("partial batch ran")
		}
	}
}

func TestCodeBudget(t *testing.T) {
	s := newScenario(t, proposeWrite)
	for _, args := range [][]string{{"--token-budget", "1"}, {"--byte-upper-bound"}, {"--token-budget", "0", "--byte-upper-bound"}} {
		if _, err := s.invoke(t.Context(), append(args, "--prompt", "create")...); err == nil {
			t.Fatal("accepted incomplete budget", args)
		}
	}
	r, err := s.invoke(t.Context(), "--prompt", "create", "--token-budget", "1", "--byte-upper-bound")
	if !errors.Is(err, ports.ErrLimit) || r.Status != ports.Failed || r.ChargedTokens != 0 || len(r.Proposals) != 0 || s.requests.Load() != 0 {
		t.Fatal("initial request exceeded budget", r, err)
	}
	if _, err := os.Stat(filepath.Join(s.work, "new.go")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("write after budget refusal")
	}

	s.flags = append(s.flags, "--session", "bounded", "--token-budget", "65536", "--byte-upper-bound")
	p := s.do("--prompt", "create")
	token := p.Proposals[0].Token
	if _, err := s.invoke(t.Context(), "--action", "approve", "--token", token, "--token-budget", "65537"); !errors.Is(err, ports.ErrBinding) {
		t.Fatal("changed budget", err)
	}
	done := s.do("--action", "approve", "--token", token)
	if done.Status != ports.Completed || done.ChargedTokens <= p.ChargedTokens || done.EstimatedAttempts != 2 {
		t.Fatal("missing accounting", done)
	}
	next, err := s.invoke(t.Context(), "--action", "resume", "--prompt", strings.Repeat("a", 65536))
	if !errors.Is(err, ports.ErrLimit) || next.ChargedTokens != done.ChargedTokens || s.requests.Load() != 2 {
		t.Fatal("over-budget continuation", err, next.Status, next.ChargedTokens, s.requests.Load())
	}
}

type pastClock struct{}

func (pastClock) Now() time.Time                                  { return time.Now().Add(-time.Hour) }
func (pastClock) AfterFunc(d time.Duration, f func()) ports.Timer { return time.AfterFunc(d, f) }

func TestCodeExpiredApproval(t *testing.T) {
	s := newScenario(t, proposeWrite)
	cfg := s.config()
	cfg.Clock = pastClock{}
	if err := (codeOptions{workspace: s.work, action: "start"}).run(t.Context(), cfg, "sample", "create", io.Discard); err != nil {
		t.Fatal(err)
	}
	p := s.do("--action", "pending")
	if len(p.Proposals) != 1 || !strings.Contains(p.Proposals[0].Blocked, "expired") {
		t.Fatal(p)
	}
	token := p.Proposals[0].Token
	if _, err := s.invoke(t.Context(), "--action", "approve", "--token", token); err == nil {
		t.Fatal("accepted expired approval")
	}
	if settled := s.do("--action", "resume"); settled.Status != ports.Failed || len(settled.Proposals) != 0 || s.requests.Load() != 1 {
		t.Fatal(settled)
	}
	if _, err := os.Stat(filepath.Join(s.work, "new.go")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("expired write")
	}
}

func TestCodeBoundaries(t *testing.T) {
	dir, state := t.TempDir(), t.TempDir()
	if w, err := openWorkspace(dir, dir); err == nil {
		w.close()
		t.Fatal("state inside workspace")
	}
	w, err := openWorkspace(dir, state)
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	if other, err := openWorkspace(dir, state); !errors.Is(err, ports.ErrLocked) {
		if other != nil {
			other.close()
		}
		t.Fatal("workspace lock", err)
	}
	outside := filepath.Join(state, "outside")
	if err := os.WriteFile(outside, []byte("outside"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(outside, filepath.Join(dir, "hard")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(state, filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "large"), make([]byte, fileLimit+1), 0600); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"../outside", outside, ".git/config", "a/../b", "a\\b", "link/outside", "hard", "large", "."} {
		b, _ := json.Marshal(arguments{Path: path})
		if a, err := parseArgs("read", b); err == nil {
			if _, f, err := w.inspect(a, false); err == nil {
				if f != nil {
					f.Close()
				}
				t.Fatalf("accepted %q", path)
			}
		}
	}
	if _, err := (snapshot{Content: "aaa"}).proposed("edit", arguments{Old: "aa"}); err == nil {
		t.Fatal("overlapping edit")
	}
	ctx, cancelCheck := context.WithCancel(t.Context())
	cancelCheck()
	if _, err := w.check(ctx, "package p"); !errors.Is(err, context.Canceled) {
		t.Fatal("formatter ignored cancellation", err)
	}
	for _, expired := range []bool{true, false} {
		ctx, cancel := context.WithCancel(t.Context())
		w.deadline = time.Now()
		if !expired {
			w.deadline = w.deadline.Add(time.Minute)
			cancel()
		}
		w.execute(ctx, "write", json.RawMessage(createFile))
		cancel()
		if _, err := os.Stat(filepath.Join(dir, "new.go")); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("canceled or expired write")
		}
	}
	diff, err := w.check(t.Context(), "package p\n"+strings.Repeat("var x=1\n", 2500))
	if err != nil || len(diff) > diffLimit+100 || !strings.Contains(diff, "[output truncated]") {
		t.Fatal("unbounded diff", len(diff), err)
	}
}

func TestCodeFormatterBinding(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "work")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	w, err := openWorkspace(dir, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	if err := os.Rename(dir, dir+"-old"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if result, err := w.check(t.Context(), "package p"); err != nil || !strings.Contains(result, "changed") {
		t.Fatal("formatter used a different directory", result, err)
	}
}

// Inject a failure between the actual write and the durable outcome.
// Keep the same workspace binding, approval checks and encrypted store.
func (s *scenario) loseWriteResult(t *testing.T, token string, afterWrite func()) {
	t.Helper()
	w, err := openWorkspace(s.work, s.dir)
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	cfg := s.config()
	w.configure(&cfg, "sample")
	for i, spec := range cfg.Tools {
		if spec.Definition.Name == "write" {
			cfg.Tools[i].Execute = func(ctx context.Context, b json.RawMessage) (string, error) {
				result, err := spec.Execute(ctx, b)
				if err == nil && strings.HasPrefix(result, "written") {
					afterWrite()
					return "", io.ErrUnexpectedEOF
				}
				return result, err
			}
		}
	}
	var approved ports.ControlCommand
	cfg.AuthorizeControl = func(_ context.Context, c ports.ControlCommand) error {
		if c == approved && c.Kind == ports.Approve {
			return nil
		}
		return ports.ErrDenied
	}
	rt, err := core.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close(context.Background())
	v, err := rt.Replay(t.Context(), "local", "sample")
	if err != nil || v.Pending == nil {
		t.Fatal("missing approval", err)
	}
	w.deadline = v.Pending.Deadline
	approved, err = (codeOptions{action: "approve", token: token}).control(v, w.report(v))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rt.SubmitControl(t.Context(), approved); !errors.Is(err, ports.ErrUnverified) {
		t.Fatal(err)
	}
}

func TestCodeUnknownOutcome(t *testing.T) {
	s := newScenario(t, proposeWrite)
	r := s.do("--prompt", "create")
	s.loseWriteResult(t, r.Proposals[0].Token, func() {})
	path := filepath.Join(s.work, "new.go")
	if data, _ := os.ReadFile(path); string(data) != "package p" {
		t.Fatal("write did not run")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	v, err := s.invoke(t.Context(), "--action", "resume", "--prompt", "continue")
	if !errors.Is(err, ports.ErrUnverified) || v.Status != ports.NeedsVerification || len(v.Unverified) != 1 {
		t.Fatal(v, err)
	}
	result := s.do("--action", "verify", "--token", v.Unverified[0].Reference, "--conclusion", "succeeded", "--evidence", "manual-inspection")
	if len(result.Unverified) != 0 || s.requests.Load() != 1 {
		t.Fatal(result)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("unknown write repeated")
	}
}

func TestCodeCrashRecovery(t *testing.T) {
	const crash = 77
	if args := flag.Args(); len(args) == 5 && args[0] == "crash-after-write" {
		s := &scenario{dir: args[1], work: args[2], endpoint: args[3]}
		s.loseWriteResult(t, args[4], func() { os.Exit(crash) })
		t.Fatal("did not exit after write")
	}
	s := newScenario(t, proposeWrite)
	p := s.do("--prompt", "create")
	token := p.Proposals[0].Token
	child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestCodeCrashRecovery$", "--", "crash-after-write", s.dir, s.work, s.endpoint, token)
	output, err := child.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != crash {
		t.Fatalf("unexpected exit %v: %s", err, output)
	}
	path := filepath.Join(s.work, "new.go")
	if data, err := os.ReadFile(path); err != nil || string(data) != "package p" {
		t.Fatal("missing write", err)
	}
	replay := func() string {
		var b bytes.Buffer
		if err := run(t.Context(), []string{"replay", "--dir", s.dir, "--session", "sample"}, nil, &b); err != nil {
			t.Fatal(err)
		}
		return b.String()
	}
	var before ports.ReplayView
	raw := replay()
	if json.Unmarshal([]byte(raw), &before) != nil || before.Status != ports.Running || before.LastSeq <= p.LastSeq || replay() != raw {
		t.Fatal("replay changed interrupted history", before.Status, before.LastSeq)
	}
	v, err := s.invoke(t.Context(), "--action", "resume")
	if !errors.Is(err, ports.ErrUnverified) || v.Status != ports.NeedsVerification || len(v.Unverified) != 1 || v.Unverified[0].CallID != "one" {
		t.Fatal(v, err)
	}
	ref := v.Unverified[0].Reference
	verify := func(conclusion string) (codeReport, error) {
		return s.invoke(t.Context(), "--action", "verify", "--token", ref, "--conclusion", conclusion, "--evidence", "inspection")
	}
	uncertain, err := verify("inconclusive")
	if !errors.Is(err, ports.ErrUnverified) || len(uncertain.Unverified) != 1 || uncertain.Unverified[0].Conclusion != ports.Inconclusive {
		t.Fatal("cleared without evidence", uncertain, err)
	}
	if _, err := s.invoke(t.Context(), "--action", "resume", "--prompt", "continue"); !errors.Is(err, ports.ErrUnverified) {
		t.Fatal("advanced while blocked", err)
	}
	verified, err := verify("succeeded")
	if err != nil || len(verified.Unverified) != 0 || verified.Verification == nil || verified.Verification.Conclusion != ports.ConfirmedSuccess || verified.Verification.Evidence != "inspection" {
		t.Fatal(verified, err)
	}
	if _, err := verify("failed"); err == nil {
		t.Fatal("accepted another conclusion")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if _, err := s.invoke(t.Context(), "--action", "approve", "--token", token); err == nil {
		t.Fatal("reused approval")
	}
	if r := s.do("--action", "resume"); r.Status != ports.Interrupted || s.requests.Load() != 1 {
		t.Fatal("repeated work", r)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("verified write repeated")
	}
}
