package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/izhl/z-harness/api/ports"
)

type consoleProcess struct {
	t     *testing.T
	cmd   *exec.Cmd
	in    io.WriteCloser
	out   bytes.Buffer
	lines chan string
	trace []ports.HookEvent
}

func buildCLI(t *testing.T) string {
	t.Helper()
	binary := filepath.Join(t.TempDir(), "harness")
	if b, err := exec.CommandContext(t.Context(), "go", "build", "-mod=readonly", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatal(err, string(b))
	}
	return binary
}

func launchCLI(t *testing.T, binary string, args ...string) *consoleProcess {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	t.Cleanup(cancel)
	p := &consoleProcess{t: t, cmd: exec.CommandContext(ctx, binary, args...), lines: make(chan string, 128)}
	p.cmd.Stdout = &p.out
	var err error
	p.in, err = p.cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stderr, err := p.cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		defer close(p.lines)
		scanner := bufio.NewScanner(stderr)
		scanner.Buffer(nil, 1<<20)
		for scanner.Scan() {
			select {
			case p.lines <- scanner.Text():
			case <-ctx.Done():
				return
			}
		}
	}()
	t.Cleanup(func() {
		p.in.Close()
		cancel()
		if p.cmd.ProcessState == nil {
			p.cmd.Wait()
		}
	})
	return p
}

func (p *consoleProcess) send(s string) {
	p.t.Helper()
	if _, err := fmt.Fprintln(p.in, s); err != nil {
		p.t.Fatal(err)
	}
}

func (p *consoleProcess) until(fragment string) string {
	p.t.Helper()
	timer := time.NewTimer(45 * time.Second)
	defer timer.Stop()
	for {
		select {
		case line, ok := <-p.lines:
			if !ok {
				p.t.Fatalf("closed before %q", fragment)
			}
			if strings.Contains(line, "HIDDEN") || strings.Contains(line, "WARNING: DATA RACE") {
				p.t.Fatal("private data in console")
			}
			p.captureHook(line)
			if strings.Contains(line, fragment) {
				return line
			}
		case <-timer.C:
			p.t.Fatalf("timeout waiting for %q", fragment)
		}
	}
}

func (p *consoleProcess) captureHook(line string) {
	if strings.HasPrefix(line, `{"hook":`) {
		var e ports.HookEvent
		if json.Unmarshal([]byte(line), &e) != nil {
			p.t.Fatal("malformed hook trace")
		}
		p.trace = append(p.trace, e)
	}
}

func (p *consoleProcess) finish(ok bool) {
	p.t.Helper()
	p.in.Close()
	for line := range p.lines {
		p.captureHook(line)
		if strings.Contains(line, "HIDDEN") || strings.Contains(line, "WARNING: DATA RACE") {
			p.t.Fatal("private data in console")
		}
	}
	if err := p.cmd.Wait(); (err == nil) != ok {
		p.t.Fatalf("unexpected exit %v", err)
	}
	if strings.Contains(p.out.String(), "HIDDEN") {
		p.t.Fatal("private data on stdout")
	}
}

const streamEnd = "data: {\"choices\":[{\"delta\":{\"content\":\"done\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"

func TestLiveStream(t *testing.T) {
	binary := buildCLI(t)
	dir := t.TempDir()
	gate := make(chan struct{})
	var n atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Stream   bool
			Messages []ports.Message
			Tools    []any
		}
		if json.NewDecoder(r.Body).Decode(&req) != nil || !req.Stream || len(req.Tools) != 0 {
			t.Error("invalid plain stream")
			return
		}
		i := n.Add(1)
		want := []string{"start", "one", "two", "third", "fourth"}
		if int(i) > len(want) || req.Messages[len(req.Messages)-1].Content != want[i-1] {
			t.Errorf("incorrect input at step %d", i)
			return
		}
		if i == 1 {
			io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"Bearer HIDDEN\"}}]}\n\n")
			frame := "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"HIDDEN\",\"content\":\"你好\"}}]}\n\n"
			cut := strings.Index(frame, "你") + 1
			io.WriteString(w, frame[:cut])
			w.(http.Flusher).Flush()
			io.WriteString(w, frame[cut:])
			w.(http.Flusher).Flush()
			select {
			case <-gate:
			case <-r.Context().Done():
				return
			}
		}
		io.WriteString(w, streamEnd)
	}))
	t.Cleanup(server.Close)
	common := []string{"--dir", dir, "--session", "sample"}
	route := append([]string{"--model", "local", "--endpoint", server.URL + "/chat"}, common...)
	p := launchCLI(t, binary, append([]string{"run", "--live", "--prompt", "start"}, route...)...)
	line := p.until("你好")
	var first struct{ Seq uint64 }
	if json.Unmarshal([]byte(line), &first) != nil || first.Seq == 0 {
		t.Fatal("missing cursor")
	}
	for _, cmd := range []string{"/steer one", "/steer two", "/follow third", "/follow fourth"} {
		p.send(cmd)
		p.until(`"type":"queued"`)
	}
	close(gate)
	p.finish(true)
	if n.Load() != 5 || !json.Valid(p.out.Bytes()) {
		t.Fatal("queue not drained or receipt polluted")
	}
	for _, mode := range []string{"replay", "resume"} {
		args := append([]string{mode, "--after", strconv.FormatUint(first.Seq, 10)}, common...)
		if mode == "resume" {
			args = append(args, "--stream", "--model", "local", "--endpoint", server.URL+"/chat")
		}
		out, err := exec.CommandContext(t.Context(), binary, args...).Output()
		if err != nil || bytes.Contains(out, []byte("你好")) || bytes.Count(out, []byte(`"text":"done"`)) != 5 || n.Load() != 5 {
			t.Fatalf("%s suffix failed: %v", mode, err)
		}
	}
}

func TestLiveCancel(t *testing.T) {
	binary := buildCLI(t)
	for _, interrupt := range []bool{false, true} {
		stopped := make(chan struct{})
		var n atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.Copy(io.Discard, r.Body)
			if n.Add(1) != 1 {
				t.Error("extra dispatch")
				return
			}
			io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"waiting\"}}]}\n\n")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			close(stopped)
		}))
		t.Cleanup(server.Close)
		p := launchCLI(t, binary, "run", "--live", "--prompt", "start", "--session", "sample", "--dir", t.TempDir(), "--endpoint", server.URL+"/chat", "--model", "local")
		p.until("waiting")
		p.send("/follow never")
		p.until(`"type":"queued"`)
		if interrupt {
			if err := p.cmd.Process.Signal(os.Interrupt); err != nil {
				t.Fatal(err)
			}
		} else {
			p.send("/cancel")
		}
		p.until("canceled")
		p.finish(false)
		select {
		case <-stopped:
		case <-time.After(5 * time.Second):
			t.Fatal("request still running")
		}
	}
}

func TestLiveDisconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	binary := buildCLI(t)
	for _, live := range []bool{true, false} {
		gate := make(chan struct{})
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.Copy(io.Discard, r.Body)
			io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"prefix\"}}]}\n\n")
			w.(http.Flusher).Flush()
			if live {
				select {
				case <-gate:
				case <-r.Context().Done():
					return
				}
			}
			io.WriteString(w, streamEnd)
		}))
		t.Cleanup(server.Close)
		flag := "--stream"
		if live {
			flag = "--live"
		}
		cmd := exec.CommandContext(ctx, binary, "run", flag, "--session", "sample", "--dir", t.TempDir(), "--endpoint", server.URL+"/chat", "--model", "local", "--prompt", "start")
		var b bytes.Buffer
		cmd.Stdout = &b
		pipe, err := cmd.StderrPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err = cmd.Start(); err != nil {
			t.Fatal(err)
		}
		scanner := bufio.NewScanner(pipe)
		if live {
			for scanner.Scan() {
				if strings.Contains(scanner.Text(), "prefix") {
					break
				}
			}
			pipe.Close()
			close(gate)
		} else if scanner.Scan() {
			t.Error("progress without --live")
		}
		if err = cmd.Wait(); err != nil {
			t.Fatal(err)
		}
		var receipt ports.CommandReceipt
		if json.Unmarshal(b.Bytes(), &receipt) != nil || receipt.Status != ports.Completed || receipt.Output != "prefixdone" {
			t.Fatal("viewer disconnect affected receipt")
		}
	}
}
