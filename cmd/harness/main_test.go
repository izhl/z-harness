package main

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

// CLI 每次调用都重新构造 Runtime，验证按父批尾分叉、同键重试及隔离续跑。
func TestCLIFork(t *testing.T) {
	dir := t.TempDir()
	invoke := func(args ...string) []byte {
		t.Helper()
		var out bytes.Buffer
		if err := run(t.Context(), append(args, "--dir", dir), strings.NewReader(""), &out); err != nil {
			t.Fatal(err)
		}
		return out.Bytes()
	}
	invoke("run", "--offline", "--session", "p", "--prompt", "hello")
	before := invoke("replay", "--session", "p")
	var parent ports.ReplayView
	if err := json.Unmarshal(before, &parent); err != nil {
		t.Fatal(err)
	}
	tail := strconv.FormatUint(uint64(parent.LastSeq), 10)
	if err := run(t.Context(), []string{"fork", "q", "--session", "p", "--through", tail, "--dir", dir}, nil, io.Discard); !errors.Is(err, ports.ErrConfig) {
		t.Fatal("ambiguous parent", err)
	}
	out := invoke("fork", "p", "--through", tail, "--command", "stable")
	var receipt ports.CommandReceipt
	if err := json.Unmarshal(out, &receipt); err != nil || receipt.ChildSessionID == "" {
		t.Fatal(string(out), err)
	}
	id := string(receipt.ChildSessionID)
	invoke("resume", "--offline", "--session", id, "--prompt", "new")
	if !bytes.Equal(out, invoke("fork", "--session", "p", "--offline", "--through", tail, "--command", "stable")) {
		t.Fatal("fork retry changed receipt")
	}
	if !bytes.Equal(before, invoke("replay", "--session", "p")) {
		t.Fatal("parent changed")
	}
	var child ports.ReplayView
	if err := json.Unmarshal(invoke("replay", "--session", id), &child); err != nil || child.Fork == nil ||
		child.Fork.SeedLength != len(parent.Messages) || len(child.Messages) != 4 || child.Messages[3].Content != "new" {
		t.Fatal(child, err)
	}
}

func TestCLI(t *testing.T) {
	dir := t.TempDir()
	invoke := func(mode string, extra ...string) (string, error) {
		t.Helper()
		args := append([]string{mode, "--dir", dir, "--session", "sample"}, extra...)
		var out bytes.Buffer
		err := run(t.Context(), args, strings.NewReader("第一条"), &out)
		return out.String(), err
	}
	if _, err := invoke("run", "--offline", "--command", "first"); err != nil {
		t.Fatal(err)
	}
	if _, err := invoke("resume", "--offline", "--command", "second", "--prompt", "第二条"); err != nil {
		t.Fatal(err)
	}
	text, err := invoke("replay")
	var view ports.ReplayView
	if err != nil || json.Unmarshal([]byte(text), &view) != nil || len(view.Messages) != 4 || view.Messages[1].Content != "第一条" || view.Messages[3].Content != "第二条" {
		t.Fatalf("%s %v", text, err)
	}
	again, err := invoke("replay")
	if err != nil || again != text {
		t.Fatalf("replay changed state %v", err)
	}
	if err = os.Remove(filepath.Join(dir, "keys", "local", "sample.key")); err != nil {
		t.Fatal(err)
	}
	if out, err := invoke("replay"); !errors.Is(err, ports.ErrKeyUnavailable) || out != "" {
		t.Fatalf("missing key %s %v", out, err)
	}
}

// 从标准输入接纳用户文本，派发时才读取凭据。重启后拒绝路由漂移和同键异文。
func TestCLIHTTP(t *testing.T) {
	dir := t.TempDir()
	key := rand.Text()
	t.Setenv("Z_HARNESS_API_KEY", key)
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		body, err := io.ReadAll(r.Body)
		if bytes.Contains(body, []byte(`"tools":`)) {
			t.Error("ordinary runs must not expose tools")
		}
		if err != nil || r.URL.Path != "/chat" || r.Header.Get("Authorization") != "Bearer "+key ||
			bytes.Contains(body, []byte(key)) || !bytes.Contains(body, []byte("从标准输入读取")) {
			t.Error("请求路径、凭据或正文有误")
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"choices":[{"message":{"role":"assistant","content":"已接收"},"finish_reason":"stop"}]}`)
	}))
	defer server.Close()
	invoke := func(mode string, extra ...string) (string, error) {
		args := append([]string{mode, "--dir", dir, "--session", "local"}, extra...)
		var out bytes.Buffer
		err := run(t.Context(), args, strings.NewReader("从标准输入读取"), &out)
		if strings.Contains(out.String(), key) || err != nil && strings.Contains(err.Error(), key) {
			t.Fatal("凭据泄漏")
		}
		return out.String(), err
	}
	route := []string{"--endpoint", server.URL + "/chat", "--use-env-key", "--model", "a"}
	first, err := invoke("run", append(route, "--command", "first")...)
	if err != nil || !strings.Contains(first, "已接收") {
		t.Fatalf("模型调用失败 %v", err)
	}
	if _, err := invoke("resume", "--endpoint", server.URL+"/chat", "--model", "b"); !errors.Is(err, ports.ErrBinding) {
		t.Fatal(err)
	}
	if _, err := invoke("resume", append(route, "--command", "first", "--prompt", "changed")...); !errors.Is(err, ports.ErrCommandConflict) {
		t.Fatal(err)
	}
	if _, err := invoke("replay", "--use-env-key"); !errors.Is(err, ports.ErrConfig) {
		t.Fatal(err)
	}
	t.Setenv("Z_HARNESS_API_KEY", "")
	if replay, err := invoke("replay"); err != nil || !strings.Contains(replay, "已接收") || requests.Load() != 1 {
		t.Fatalf("无模型凭据的回放失败 %v", err)
	}
}
