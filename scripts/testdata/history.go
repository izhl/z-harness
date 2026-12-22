// 同一消费程序分别链接旧模块和候选。可执行文件及加密日志均放在验证器的临时目录中。
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

const parent = "history"
const tenant = "local"

func check(err error) {
	if err != nil {
		panic(err)
	}
}

type model struct {
	calls  int
	reject bool
}

func (*model) Prepare(_ context.Context, r ports.ModelRequest) (json.RawMessage, error) {
	return json.Marshal(r)
}

func (m *model) Send(_ context.Context, wire json.RawMessage, start func() error) (ports.ModelResponse, error) {
	m.calls++
	var r ports.ModelRequest
	check(json.Unmarshal(wire, &r))
	check(start())
	last := r.Messages[len(r.Messages)-1]
	if m.reject && m.calls == 2 {
		return ports.ModelResponse{FinishReason: "tool_calls", ToolCalls: []ports.ToolCall{{
			ID: "proposal", Name: "context_propose", Arguments: json.RawMessage(fmt.Sprintf(`{"reference":%q,"summary":"summary"}`, strings.Repeat("a", 64))),
		}}}, nil
	}
	if last.Role == "user" {
		call := ports.ToolCall{ID: "lookup", Name: "lookup", Arguments: json.RawMessage("{}")}
		switch last.Content {
		case "first":
		case "second":
			_, suffix, ok := strings.Cut(r.Messages[2].Content, "[ref:")
			if !ok {
				panic("missing excerpt")
			}
			call.ID, call.Name = "read", "context_read"
			call.Arguments = json.RawMessage(fmt.Sprintf(`{"reference":%q,"offset":4500,"limit":9}`, strings.TrimSuffix(suffix, "]")))
		default:
			return ports.ModelResponse{FinishReason: "stop", Content: "continued"}, nil
		}
		return ports.ModelResponse{FinishReason: "tool_calls", ToolCalls: []ports.ToolCall{call}}, nil
	}
	return ports.ModelResponse{FinishReason: "stop", Content: "done"}, nil
}

func settings(dir string, m *model) api.Options {
	return api.Options{
		TenantID: tenant, Subject: tenant, Profile: "history-1", Model: m,
		DataDir: filepath.Join(dir, "data"), KeyDir: filepath.Join(dir, "keys"),
		MaxToolResultBytes: 128, Context: ports.ContextOptions{Tools: true, ExcerptBytes: 32},
		AuthorizeControl: func(context.Context, ports.ControlCommand) error { return nil },
		AuthorizeContext: func(_ context.Context, a ports.ContextAccess) error {
			whole := a.Offset == 0 && a.Limit == 4509
			part := a.Offset == 4500 && a.Limit == 9
			if a.Operation == "read" && (!whole && !part || a.ToolCallID != "lookup" || a.SourceSessionID != parent) {
				return ports.ErrDenied
			}
			return nil
		},
		Policy: func(context.Context, ports.TenantID, ports.SessionID, ports.ToolCall) error { return nil },
		Tools: []ports.ToolSpec{{Definition: ports.ToolDefinition{Name: "lookup", Schema: json.RawMessage(`{"type":"object"}`)}, Version: "1", Class: ports.ReadOnly,
			Execute: func(context.Context, json.RawMessage) (string, error) {
				return strings.Repeat("x", 4500) + "retrieved", nil
			}}},
	}
}

func write(ctx context.Context, h api.AgentHandle, id ports.CommandID) {
	receipt, err := h.Inject(ctx, id, ports.InboxEntry{Text: string(id)})
	check(err)
	if receipt.Status != ports.Completed {
		panic("unexpected status")
	}
}

func record(ctx context.Context, r api.Runtime) ports.SessionID {
	h, err := r.Create(ctx, ports.CreateOptions{TenantID: tenant, SessionID: parent})
	check(err)
	write(ctx, h, "first")
	write(ctx, h, "second")
	seed, err := r.Replay(ctx, tenant, parent)
	check(err)
	if seed.Context.Version != 1 || seed.Messages[6].Content != "retrieved" {
		panic("missing read or compaction")
	}
	f, err := r.SubmitControl(ctx, ports.ControlCommand{TenantID: tenant, SessionID: parent, Kind: ports.Fork, ID: "branch", ThroughSeq: seed.LastSeq})
	check(err)
	_, err = h.(api.ContextEditor).EditContext(ctx, ports.ContextEdit{ExpectedSeq: seed.LastSeq, BaseVersion: 1, RevertsSeq: seed.Context.LastEdit})
	check(err)
	check(h.Dispose(ctx))
	return f.ChildSessionID
}

func main() {
	ctx := context.Background()
	m := &model{}
	rt, err := core.New(settings(os.Args[2], m))
	check(err)
	var child ports.SessionID
	var expected int
	switch os.Args[1] {
	case "old-rejection", "new-rejection":
		m.reject = true
		h, err := rt.Create(ctx, ports.CreateOptions{TenantID: tenant, SessionID: parent})
		check(err)
		write(ctx, h, "first")
		check(h.Dispose(ctx))
		v, err := rt.Replay(ctx, tenant, parent)
		check(err)
		if m.calls != 3 || (v.Context.Version == 1) != (os.Args[1] == "old-rejection") {
			panic("unexpected proposal decision")
		}
		check(rt.Close(ctx))
		check(json.NewEncoder(os.Stdout).Encode(v))
		return
	case "inspect", "append":
		if os.Args[1] == "append" {
			h, err := rt.Resume(ctx, tenant, parent)
			check(err)
			write(ctx, h, "new-history")
			expected = 1
		}
		v, err := rt.Replay(ctx, tenant, parent)
		check(err)
		if v.Context.Version != 1 || m.calls != expected {
			panic("legacy excerpt changed")
		}
		check(rt.Close(ctx))
		check(json.NewEncoder(os.Stdout).Encode(v))
		return
	case "record":
		child = record(ctx, rt)
		expected = 4
	case "replay":
		child = ports.SessionID(os.Args[3])
	case "resume":
		child = ports.SessionID(os.Args[3])
		for _, id := range []ports.SessionID{parent, child} {
			h, err := rt.Resume(ctx, tenant, id)
			check(err)
			write(ctx, h, ports.CommandID("new-"+string(id)))
			check(h.Dispose(ctx))
		}
		expected = 2
	default:
		panic("unexpected action")
	}
	p, err := rt.Replay(ctx, tenant, parent)
	check(err)
	c, err := rt.Replay(ctx, tenant, child)
	check(err)
	if p.Context.Version != 2 || c.Context.Version != 1 || c.Fork == nil || m.calls != expected {
		panic("invalid history")
	}
	check(rt.Close(ctx))
	check(json.NewEncoder(os.Stdout).Encode([]ports.ReplayView{p, c}))
}
