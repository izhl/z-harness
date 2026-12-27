//go:build linux || darwin

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/izhl/z-harness/api/ports"
)

const (
	fileLimit   = 32 << 10
	diffLimit   = 16 << 10
	toolTimeout = 5 * time.Second
)

type workspace struct {
	requirements       []string
	taskHistory        func(context.Context) (ports.ReplayView, error)
	readOnly           bool
	root               *os.Root
	lock               *os.File
	formatter, profile string
	repair             *repairSession
	// Only a batch already pending when this invocation started can be approved.
	deadline time.Time
}

func identity(info os.FileInfo) string {
	st := info.Sys().(*syscall.Stat_t)
	return fmt.Sprintf("%d/%d", st.Dev, st.Ino)
}

// Compare ancestors by identity, including on case-insensitive filesystems.
func contains(dir os.FileInfo, path string) bool {
	for {
		info, err := os.Stat(path)
		if err != nil || os.SameFile(info, dir) {
			return true
		}
		parent := filepath.Dir(path)
		if parent == path {
			return false
		}
		path = parent
	}
}

func canonical(path string) (string, error) {
	if path == "" {
		return "", ports.ErrConfig
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(abs)
}

func openWorkspace(path, state string) (*workspace, error) {
	dir, err := canonical(path)
	if err != nil {
		return nil, err
	}
	state, err = canonical(state)
	if err != nil {
		return nil, errors.New("create a separate state directory first")
	}
	info, err := os.Stat(dir)
	if err != nil || !info.IsDir() {
		return nil, ports.ErrConfig
	}
	other, err := os.Stat(state)
	if err != nil || !other.IsDir() || contains(info, state) || contains(other, dir) {
		return nil, errors.New("workspace and state must be disjoint directories")
	}
	bin, err := exec.LookPath("gofmt")
	if err != nil || !filepath.IsAbs(bin) {
		return nil, errors.New("gofmt required on a trusted absolute PATH")
	}
	bin, err = canonical(bin)
	if err != nil || contains(info, bin) {
		return nil, errors.New("gofmt must be outside the workspace")
	}
	exe, err := os.Stat(bin)
	if err != nil || !exe.Mode().IsRegular() {
		return nil, ports.ErrConfig
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	lock, err := root.Open(".")
	if err != nil {
		root.Close()
		return nil, err
	}
	w := &workspace{root: root, lock: lock, formatter: bin}
	actual, err := lock.Stat()
	if err != nil || !os.SameFile(info, actual) || syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
		w.close()
		return nil, ports.ErrLocked
	}
	w.profile = w.binding(info, exe)
	return w, nil
}

func (w *workspace) binding(dir, exe os.FileInfo) string {
	return fmt.Sprintf("coding-v1 %q %s %q %s %d %d", w.root.Name(), identity(dir), w.formatter, identity(exe), exe.Size(), exe.ModTime().UnixNano())
}

func (w *workspace) close() { w.lock.Close(); w.root.Close() }

type arguments struct {
	Path     string `json:"path"`
	Revision string `json:"revision"`
	Old      string `json:"old"`
	New      string `json:"new"`
	Content  string `json:"content"`
}

func validatePath(path string) error {
	if len(path) > 512 || !fs.ValidPath(path) || strings.ContainsAny(path, `\`) || strings.IndexFunc(path, unicode.IsControl) >= 0 {
		return ports.ErrInvalidArguments
	}
	for _, part := range strings.Split(path, "/") {
		if strings.HasPrefix(part, ".") {
			return ports.ErrDenied
		}
	}
	return nil
}

func parseArgs(name string, raw json.RawMessage) (arguments, error) {
	var a arguments
	if json.Unmarshal(raw, &a) != nil {
		return a, ports.ErrInvalidArguments
	}
	if err := validatePath(a.Path); err != nil {
		return a, err
	}
	if len(a.Old) > fileLimit || len(a.New) > fileLimit || len(a.Content) > fileLimit || strings.ContainsRune(a.New+a.Content, 0) ||
		(name == "edit" && a.Old == "") || (name == "check" && !strings.HasSuffix(a.Path, ".go")) ||
		(name != "read" && len(a.Revision) != 64 && !(name == "write" && a.Revision == "missing")) {
		return a, ports.ErrInvalidArguments
	}
	return a, nil
}

type snapshot struct {
	Revision string `json:"revision"`
	Content  string `json:"content"`
}

func (w *workspace) inspect(a arguments, writable bool) (snapshot, *os.File, error) {
	var empty snapshot
	parts := strings.Split(a.Path, "/")
	var target os.FileInfo
	for i := range parts {
		info, err := w.root.Lstat(strings.Join(parts[:i+1], "/"))
		if i == len(parts)-1 && errors.Is(err, fs.ErrNotExist) {
			return snapshot{Revision: "missing"}, nil, nil
		}
		if err != nil || info.Mode()&os.ModeSymlink != 0 || i == len(parts)-1 && !info.Mode().IsRegular() {
			return empty, nil, ports.ErrDenied
		}
		target = info
	}
	flags := os.O_RDONLY
	if writable {
		flags = os.O_RDWR
	}
	f, err := w.root.OpenFile(a.Path, flags|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return empty, nil, ports.ErrDenied
	}
	info, err := f.Stat()
	if err != nil || !os.SameFile(info, target) || !info.Mode().IsRegular() || info.Sys().(*syscall.Stat_t).Nlink != 1 || info.Size() > fileLimit {
		f.Close()
		return empty, nil, ports.ErrDenied
	}
	b, err := io.ReadAll(io.LimitReader(f, fileLimit+1))
	if err != nil || len(b) > fileLimit || !utf8.Valid(b) || bytes.IndexByte(b, 0) >= 0 {
		f.Close()
		return empty, nil, ports.ErrDenied
	}
	return w.snapshot(a.Path, info, string(b)), f, nil
}

func (w *workspace) snapshot(path string, info os.FileInfo, content string) snapshot {
	h := sha256.New()
	fmt.Fprintf(h, "%q %q %s ", w.profile, path, identity(info))
	io.WriteString(h, content)
	return snapshot{Revision: fmt.Sprintf("%x", h.Sum(nil)), Content: content}
}

func (s snapshot) proposed(name string, a arguments) (string, error) {
	if s.Revision != a.Revision {
		return "", ports.ErrDenied
	}
	switch name {
	case "write":
		return a.Content, nil
	case "edit":
		i := strings.Index(s.Content, a.Old)
		if i >= 0 && i == strings.LastIndex(s.Content, a.Old) {
			after := strings.Replace(s.Content, a.Old, a.New, 1)
			if len(after) <= fileLimit {
				return after, nil
			}
		}
	case "check":
		return s.Content, nil
	}
	return "", ports.ErrInvalidArguments
}

func (w *workspace) execute(ctx context.Context, name string, raw json.RawMessage) (result string, err error) {
	if w.repair != nil {
		return w.executeRepair(ctx, name, raw)
	}
	a, err := parseArgs(name, raw)
	if err != nil {
		return "invalid arguments", nil
	}
	s, f, err := w.inspect(a, name == "edit" || name == "write")
	if err != nil {
		return "file unavailable or unsafe", nil
	}
	defer func() {
		if f != nil {
			err = errors.Join(err, f.Close())
		}
	}()
	if name == "read" {
		b, err := json.Marshal(s)
		return string(b), err
	}
	after, err := s.proposed(name, a)
	if err != nil {
		return "stale revision or invalid change; read again", nil
	}
	if ctx.Err() != nil || !time.Now().Before(w.deadline) {
		return "canceled or expired", nil
	}
	if name == "check" {
		return w.check(ctx, s.Content)
	}
	// Reuse the inspected descriptor, never truncate by name. After the
	// first mutation any error must reach the runtime as an unknown outcome.
	if f == nil {
		f, err = w.root.OpenFile(a.Path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return "cannot create file", nil
		}
	}
	if err = writeSource(f, after); err != nil {
		return "", err
	}
	if len(w.requirements) > 0 {
		info, err := f.Stat()
		if err != nil {
			return "", err
		}
		receipt := writeReceipt{Revision: w.snapshot(a.Path, info, after).Revision, SHA256: contentDigest(after), Changed: s.Revision == "missing" || after != s.Content}
		data, err := json.Marshal(receipt)
		return string(data), err
	}
	return "written; read again for a fresh revision", nil
}

func writeSource(f *os.File, after string) error {
	_, err := f.WriteAt([]byte(after), 0)
	if err == nil {
		err = f.Truncate(int64(len(after)))
	}
	if err == nil {
		err = f.Sync()
	}
	return err
}

type boundedOutput struct {
	buf     bytes.Buffer
	clipped bool
}

func (b *boundedOutput) Write(p []byte) (int, error) {
	n := min(len(p), diffLimit-b.buf.Len())
	b.buf.Write(p[:n])
	if n < len(p) {
		b.clipped = true
	}
	return len(p), nil
}

func (w *workspace) check(ctx context.Context, source string) (string, error) {
	// The process resolves these names again, outside the open root.
	dir, err := os.Lstat(w.root.Name())
	if err != nil || !dir.IsDir() {
		return "workspace unavailable or changed", nil
	}
	exe, err := os.Lstat(w.formatter)
	if err != nil || !exe.Mode().IsRegular() || w.binding(dir, exe) != w.profile {
		return "workspace or formatter changed", nil
	}
	cmd := exec.CommandContext(ctx, w.formatter, "-d")
	cmd.Dir = w.root.Name()
	cmd.Env = []string{"GOMAXPROCS=1"}
	cmd.Stdin = strings.NewReader(source)
	var output boundedOutput
	cmd.Stdout, cmd.Stderr = &output, &output
	err = cmd.Run()
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if cmd.ProcessState == nil {
		return "gofmt could not start", nil
	}
	if !cmd.ProcessState.Exited() {
		return "", err
	}
	result := fmt.Sprintf("gofmt -d exit %d\n%s", cmd.ProcessState.ExitCode(), strings.ToValidUTF8(output.buf.String(), "�"))
	if output.clipped {
		result += "\n[output truncated]"
	}
	return result, nil
}
