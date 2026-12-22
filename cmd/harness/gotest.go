//go:build linux || darwin

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"
)

const (
	testTimeout  = 25 * time.Second
	stdoutLimit  = 128 << 10
	testPackage  = "example.org/reviewed"
	moduleFile   = "module " + testPackage + "\n\ngo 1.24.0\n"
	sandboxPath  = "/usr/bin/sandbox-exec"
	goCommand    = "/usr/local/go/bin/go test -count=1 -json -mod=readonly ."
	sandboxRules = `(version 1)
(deny default)
(allow file-read-metadata sysctl-read process-fork)
(allow file-read* (literal "/" "/dev/null" "/dev/random" "/dev/urandom")
    (subpath "/System/Library") (subpath "/usr/lib") (subpath "/usr/local/go") (subpath (param "COPY")))
(allow file-write* (literal "/dev/null") (subpath (param "COPY")))
(allow process-exec (subpath "/usr/local/go") (subpath (param "COPY")))`
)

func testEnv(dir string) []string {
	return []string{"TMPDIR=" + dir, "HOME=" + dir, "GOPATH=" + dir + "/path", "GOCACHE=" + dir + "/cache",
		"GOENV=off", "GOWORK=off", "GOTOOLCHAIN=local", "GOPROXY=off", "GOSUMDB=off", "GOVCS=*:off", "GOTELEMETRY=off", "GOAUTH=off", "CGO_ENABLED=0", "GOMAXPROCS=4"}
}

// Pin both launchers and the execution contract. Never search the user's PATH for go.
func executorID() (string, error) {
	if runtime.GOOS != "darwin" {
		return "", errors.New("--go-test requires macOS")
	}
	h := sha256.New()
	fmt.Fprintf(h, "%q", []string{runtime.GOARCH, goCommand, sandboxPath, moduleFile, sandboxRules, testTimeout.String(), fmt.Sprint(stdoutLimit)})
	fmt.Fprintf(h, "%q", testEnv("$COPY"))
	for _, bin := range []string{sandboxPath, strings.Fields(goCommand)[0]} {
		for path := bin; path != "/"; path = filepath.Dir(path) {
			info, err := os.Lstat(path)
			if err != nil || info.Sys().(*syscall.Stat_t).Uid != 0 || info.Mode().Perm()&0022 != 0 || info.Mode().Perm()&0111 == 0 ||
				(path == bin && !info.Mode().IsRegular()) || (path != bin && !info.IsDir()) {
				return "", errors.New("trusted root-owned Go installation and sandbox-exec required")
			}
		}
		b, err := os.ReadFile(bin)
		if err != nil {
			return "", err
		}
		fmt.Fprintf(h, "%x", sha256.Sum256(b))
	}
	return fmt.Sprintf("%x", h.Sum(nil)), nil
}

type suiteResult struct {
	Status     string   `json:"status"`
	Revision   string   `json:"revision"`
	Exit       int      `json:"exit"`
	Passed     int      `json:"passed"`
	Failures   []string `json:"failures,omitempty"`
	Diagnostic string   `json:"diagnostic,omitempty"`
	Truncated  bool     `json:"truncated,omitempty"`
}

type suiteOutput struct {
	buf      bytes.Buffer
	cancel   context.CancelFunc
	overflow bool
}

func (o *suiteOutput) Write(p []byte) (int, error) {
	if len(p) > stdoutLimit-o.buf.Len() {
		o.overflow = true
		o.cancel()
	} else if !o.overflow {
		o.buf.Write(p)
	}
	return len(p), nil
}

func runSuite(parent context.Context, files project, limit time.Duration) (result suiteResult) {
	result = suiteResult{Status: "tool_error", Exit: -1}
	if runtime.GOOS != "darwin" {
		return
	}
	ctx, cancel := context.WithTimeout(parent, limit)
	defer cancel()
	dir, err := os.MkdirTemp("/private/tmp", "harness-test-")
	if err != nil {
		return
	}
	defer func() {
		if os.RemoveAll(dir) != nil {
			result.Status = "tool_error"
		}
	}()
	src := filepath.Join(dir, "pkg")
	if os.Mkdir(src, 0700) != nil || os.WriteFile(filepath.Join(src, "go.mod"), []byte(moduleFile), 0600) != nil {
		return
	}
	for name, s := range files {
		f, err := os.OpenFile(filepath.Join(src, name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return
		}
		_, err = f.WriteString(s.Content)
		if f.Close() != nil || err != nil {
			return
		}
	}
	args := append([]string{"-D", "COPY=" + dir, "-p", sandboxRules}, strings.Fields(goCommand)...)
	cmd := exec.CommandContext(ctx, sandboxPath, args...)
	out := suiteOutput{cancel: cancel}
	cmd.Dir, cmd.Env, cmd.Stdout = src, testEnv(dir), &out
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = time.Second
	err = cmd.Run()
	if cmd.Process != nil {
		_ = cmd.Cancel()
	}
	if cmd.ProcessState != nil {
		result.Exit = cmd.ProcessState.ExitCode()
	}
	switch {
	case out.overflow:
		result.Status, result.Truncated = "output_limit", true
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		result.Status = "timeout"
	case ctx.Err() != nil:
		result.Status = "canceled"
	case err == nil || result.Exit == 1:
		return parseSuite(out.buf.Bytes(), result.Exit)
	}
	return
}

var privateDetail = regexp.MustCompile(`(?i)authorization|bearer|password|secret|token|api[_-]?key|sk-|[a-z0-9_+=-]{32,}|/\S+/|[a-z]:\\`)

func diagnostic(s string) string {
	if privateDetail.MatchString(s) {
		return "[redacted]\n"
	}
	return s
}

// Only accept a complete single-package stream with matched test events.
// Never forward package logs, raw stderr or malformed output.
func parseSuite(data []byte, exit int) suiteResult {
	r := suiteResult{Status: "tool_error", Exit: exit}
	active := map[string]bool{}
	started, skipped := false, false
	var terminal string
	var detail strings.Builder
	for _, line := range bytes.Split(bytes.TrimSpace(data), []byte("\n")) {
		var e struct{ Package, Action, Test, Output string }
		if terminal != "" || json.Unmarshal(line, &e) != nil || e.Package != testPackage {
			return r
		}
		if !started {
			if e.Action != "start" || e.Test != "" {
				return r
			}
			started = true
			continue
		}
		if e.Test == "" {
			switch e.Action {
			case "skip", "fail", "pass":
				terminal = e.Action
			case "output":
			default:
				return r
			}
			continue
		}
		if e.Action == "run" {
			if active[e.Test] {
				return r
			}
			active[e.Test] = true
			continue
		}
		if !active[e.Test] {
			return r
		}
		switch e.Action {
		case "pause", "cont":
			continue
		case "output":
			if strings.HasPrefix(e.Output, "    ") {
				detail.WriteString(diagnostic(e.Output))
			}
			continue
		case "skip":
			skipped = true
		case "pass":
			r.Passed++
		case "fail":
			if len(r.Failures) < 16 {
				name := diagnostic(e.Test)
				if len(name) > 128 {
					name = "[redacted]"
					r.Truncated = true
				}
				r.Failures = append(r.Failures, strings.TrimSpace(name))
			} else {
				r.Truncated = true
			}
		default:
			return r
		}
		delete(active, e.Test)
	}
	if len(active) != 0 {
		return r
	}
	if exit == 1 && terminal == "fail" && len(r.Failures) > 0 {
		r.Status = "failed"
		r.Diagnostic = strings.TrimSpace(detail.String())
		if len(r.Diagnostic) > 2048 {
			n := 2048
			for !utf8.RuneStart(r.Diagnostic[n]) {
				n--
			}
			r.Diagnostic, r.Truncated = r.Diagnostic[:n], true
		}
	} else if exit == 0 && len(r.Failures) == 0 {
		switch {
		case terminal == "pass" && skipped:
			r.Status = "skipped"
		case terminal == "pass" && r.Passed > 0:
			r.Status = "passed"
		case terminal == "pass" || terminal == "skip":
			r.Status = "no_tests"
		}
	}
	return r
}
