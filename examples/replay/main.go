// Command replay 在临时目录生成合成的单工具会话，再从独立只读运行时重建两次。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

const (
	tenant  ports.TenantID  = "demo"
	session ports.SessionID = "replay"
	command ports.CommandID = "lookup"
	input                   = "查找样本 A 的颜色"
	output                  = "样本 A 是蓝色。"
)

func main() {
	if err := run(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	dir, err := os.MkdirTemp("", "replay-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	var probe sample
	if err := probe.record(ctx, dir); err != nil {
		return err
	}
	first, err := replay(ctx, dir)
	if err != nil {
		return err
	}
	second, err := replay(ctx, dir)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(first, second) || second.Status != ports.Completed ||
		second.Receipts[command].Output != output || probe.sent.Load() != 2 || probe.executed.Load() != 1 {
		return errors.New("inconsistent replay")
	}
	return json.NewEncoder(os.Stdout).Encode(second)
}

// 两次回放各自打开新的运行时，均无模型、工具与授权回调。
func replay(ctx context.Context, dir string) (ports.ReplayView, error) {
	runtime, err := core.New(options(dir))
	if err != nil {
		return ports.ReplayView{}, err
	}
	view, err := runtime.Replay(ctx, tenant, session)
	return view, errors.Join(err, runtime.Close(context.WithoutCancel(ctx)))
}

func options(dir string) api.Options {
	return api.Options{
		TenantID: tenant, Subject: "demo", Profile: "sample-v1",
		DataDir: filepath.Join(dir, "data"), KeyDir: filepath.Join(dir, "keys"),
	}
}

// sample 的计数器由模型和工具回调更新，用于验证外部调用次数。
type sample struct {
	sent, executed atomic.Int32
}

func (probe *sample) writer(dir string) (api.Runtime, error) {
	config := options(dir)
	config.Model = probe
	config.Tools = []ports.ToolSpec{{
		Definition: ports.ToolDefinition{
			Name: "color", Description: "返回样本颜色",
			Schema: json.RawMessage(`{"type":"object","properties":{"id":{"type":"string","enum":["A"]}},"required":["id"],"additionalProperties":false}`),
		},
		Version: "v1", Class: ports.ReadOnly,
		Execute: func(context.Context, json.RawMessage) (string, error) {
			probe.executed.Add(1)
			return "蓝色", nil
		},
	}}
	config.Policy = func(_ context.Context, t ports.TenantID, id ports.SessionID, call ports.ToolCall) error {
		if t != tenant || id != session || call.Name != "color" {
			return ports.ErrDenied
		}
		return nil
	}
	return core.New(config)
}

func (probe *sample) record(ctx context.Context, dir string) (err error) {
	writer, err := probe.writer(dir)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, writer.Close(context.WithoutCancel(ctx))) }()
	handle, err := writer.Create(ctx, ports.CreateOptions{TenantID: tenant, SessionID: session})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, handle.Dispose(context.WithoutCancel(ctx))) }()
	_, err = handle.Inject(ctx, command, ports.InboxEntry{Text: input})
	return err
}

func (*sample) Prepare(_ context.Context, request ports.ModelRequest) (json.RawMessage, error) {
	return json.Marshal(request)
}

func (probe *sample) Send(_ context.Context, wire json.RawMessage, start func() error) (ports.ModelResponse, error) {
	probe.sent.Add(1)
	if err := start(); err != nil {
		return ports.ModelResponse{}, err
	}
	var request ports.ModelRequest
	if err := json.Unmarshal(wire, &request); err != nil || len(request.Messages) == 0 {
		return ports.ModelResponse{}, ports.ErrModelProtocol
	}
	last := request.Messages[len(request.Messages)-1]
	answer := ports.ModelResponse{Usage: ports.Usage{InputTokens: 10, OutputTokens: 5}}
	switch last.Role {
	case "user":
		answer.FinishReason = "tool_calls"
		answer.ToolCalls = []ports.ToolCall{{ID: "color-1", Name: "color", Arguments: json.RawMessage(`{"id":"A"}`)}}
	case "tool":
		if last.Content != "蓝色" || last.ToolCallID != "color-1" {
			return ports.ModelResponse{}, ports.ErrModelProtocol
		}
		answer.FinishReason, answer.Content = "stop", output
	default:
		return ports.ModelResponse{}, ports.ErrModelProtocol
	}
	return answer, nil
}
