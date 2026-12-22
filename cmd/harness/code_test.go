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

func TestCodeTruncated(t *testing.T) {
	for _, finish := range []string{"length", "tool_calls"} {
		s := newScenario(t, func(int, []ports.Message) string {
			batch := calls(tool("first", "read", `{"path":"a"}`), tool("write", "write", createFile), tool("last", "write", `{"path":`))
			return strings.Replace(batch, `"finish_reason":"tool_calls"`, `"finish_reason":"`+finish+`"`, 1)
		})
		r, err := s.invoke(t.Context(), "--prompt", "create")
		if err == nil || len(r.Proposals) > 0 || len(r.Messages) != 0 || r.Status != ports.Failed {
			t.Fatal(err, r)
		}
		if _, err := os.Stat(filepath.Join(s.work, "new.go")); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("partial batch ran")
		}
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

// Simulate losing the result after the real write, keeping the same tool
// definitions, policy and encrypted store across a restart.
func TestCodeUnknownOutcome(t *testing.T) {
	s := newScenario(t, proposeWrite)
	r := s.do("--prompt", "create")
	func() {
		w, err := openWorkspace(s.work, s.dir)
		if err != nil {
			t.Fatal(err)
		}
		defer w.close()
		cfg := api.Options{TenantID: "local", Subject: "local", DataDir: filepath.Join(s.dir, "data"), KeyDir: filepath.Join(s.dir, "keys"),
			HTTP: &ports.HTTPOptions{Endpoint: s.endpoint, Model: "local"}}
		w.configure(&cfg, "sample")
		w.deadline = *r.Deadline
		for i, spec := range cfg.Tools {
			if spec.Definition.Name == "write" {
				cfg.Tools[i].Execute = func(ctx context.Context, b json.RawMessage) (string, error) {
					if _, err := spec.Execute(ctx, b); err != nil {
						return "", err
					}
					return "", io.ErrUnexpectedEOF
				}
			}
		}
		cfg.AuthorizeControl = func(_ context.Context, c ports.ControlCommand) error {
			if c.CallID == "one" && c.Kind == ports.Approve {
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
		if err != nil {
			t.Fatal(err)
		}
		c, err := (codeOptions{action: "approve", token: r.Proposals[0].Token}).control(v, r)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rt.SubmitControl(t.Context(), c); !errors.Is(err, ports.ErrUnverified) {
			t.Fatal(err)
		}
	}()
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
