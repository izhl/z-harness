// 独立基准程序使用固定的本地合成模型和真实日志。
package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/sessionlog/jsonl"
)

const tenant = "demo"
const root = "root"

var ctx = context.Background()

type counters struct {
	Opens                        int
	Bytes                        int64
	Scan, Tail, Prefix, Commands int64
	DecodedParent                ports.EventSeq
}

type counted struct {
	data string
	counters
}

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func (l *counted) size(id ports.SessionID) int64 {
	s, err := os.Stat(filepath.Join(l.data, "sessions", tenant, string(id)+".jsonl"))
	check(err)
	return s.Size()
}

func (l *counted) observe(id ports.SessionID, kind string, n int64, seq ports.EventSeq) {
	l.Opens++
	l.Bytes += n
	switch kind {
	case "scan", "resume", "initial", "page":
		l.Scan += n
	case "tail":
		l.Tail += n
	case "prefix":
		l.Prefix += n
	case "commands":
		l.Commands += n
	default:
		panic(kind)
	}
	if id == root {
		l.DecodedParent = max(l.DecodedParent, seq)
	}
}

func fingerprint(v ports.ReplayView) string {
	data, err := json.Marshal([]any{v.Messages, v.Receipts, v.Context.Messages, v.Context.References, v.Context.Version, v.Status, v.ChargedTokens, v.CostMicros, v.EstimatedAttempts, v.Unverified})
	check(err)
	return fmt.Sprintf("%x", sha256.Sum256(data))
}

type model struct {
	calls, total, last, usage, effects int
	tool                               bool
}

func (m *model) Prepare(_ context.Context, r ports.ModelRequest) (json.RawMessage, error) {
	// 仅在合成模型的传输层固定耗时字段，便于逐字节核对计费。
	if r.Feedback != nil {
		feedback := *r.Feedback
		feedback.ElapsedMS = 0
		r.Feedback = &feedback
	}
	return json.Marshal(r)
}
func (m *model) Send(_ context.Context, wire json.RawMessage, start func() error) (ports.ModelResponse, error) {
	check(start())
	m.calls++
	m.total += len(wire)
	m.last = len(wire)
	usage := ports.Usage{InputTokens: utf8.RuneCount(wire), OutputTokens: 5}
	m.usage += usage.InputTokens + usage.OutputTokens
	if m.tool && m.calls%2 == 1 {
		c := ports.ToolCall{ID: "read", Name: "lookup", Arguments: json.RawMessage("{}")}
		return ports.ModelResponse{FinishReason: "tool_calls", ToolCalls: []ports.ToolCall{c}, Usage: usage}, nil
	}
	return ports.ModelResponse{Content: "尚未达标。", FinishReason: "stop", Usage: usage}, nil
}

func setup(dir string, withTool bool, excerpt int) (api.Runtime, api.AgentHandle, *model, *counted) {
	data := filepath.Join(dir, "data")
	store, err := jsonl.New(data, filepath.Join(dir, "keys"))
	check(err)
	log := &counted{data: data}
	store.ObserveRead = log.observe
	var backend ports.SessionLog = store
	if len(os.Args) > 1 && os.Args[1] == "full" {
		// 外部端口只暴露原有接口，强制走完整重放。
		backend = struct{ ports.SessionLog }{store}
	}
	m := &model{tool: withTool}
	opts := api.Options{TenantID: tenant, Subject: "demo", Log: backend, Model: m, TokenBudget: 1 << 30,
		Window: ports.Window{Tokens: 262144, ByteUpperBound: true, Revision: "rune-fixture-1"},
		AuthorizeControl: func(_ context.Context, c ports.ControlCommand) error {
			if c.Kind == ports.Fork {
				return nil
			}
			return ports.ErrDenied
		}}
	if withTool {
		opts.Context.ExcerptBytes = excerpt
		opts.Policy = func(context.Context, ports.TenantID, ports.SessionID, ports.ToolCall) error { return nil }
		opts.Tools = []ports.ToolSpec{{Class: ports.ReadOnly, Version: "1",
			Definition: ports.ToolDefinition{Name: "lookup", Schema: json.RawMessage(`{"type":"object","properties":{},"additionalProperties":false}`)},
			Execute: func(context.Context, json.RawMessage) (string, error) {
				m.effects++
				return strings.Repeat("x", 8192), nil
			}}}
	}
	rt, err := core.New(opts)
	check(err)
	h, err := rt.Create(ctx, ports.CreateOptions{TenantID: tenant, SessionID: root})
	check(err)
	return rt, h, m, log
}

func branch(rt api.Runtime, child api.AgentHandle, log *counted, id ports.SessionID) (ports.SessionID, api.AgentHandle, map[string]any) {
	if id == "" {
		v, err := rt.Replay(ctx, tenant, root)
		check(err)
		receipt, err := rt.SubmitControl(ctx, ports.ControlCommand{Kind: ports.Fork, ID: "branch", TenantID: tenant, SessionID: root, ThroughSeq: v.LastSeq})
		check(err)
		id = receipt.ChildSessionID
		child, err = rt.Resume(ctx, tenant, id)
		check(err)
	}
	log.counters = counters{}
	start := time.Now()
	v, err := rt.Replay(ctx, tenant, id)
	check(err)
	replay := time.Since(start)
	if len(v.Messages) != 16 || v.Fork.SeedLength != 16 {
		panic("branch changed")
	}
	stats := map[string]any{"through": v.Fork.ThroughSeq, "fingerprint": fingerprint(v), "child_bytes": log.size(id), "replay": log.counters, "replay_ns": replay.Nanoseconds(), "messages": len(v.Messages)}
	// 单独度量读取子分支首批的两个事件，排除 Resume 自身的成本。
	sub, err := child.Subscribe(ctx, 0)
	check(err)
	log.counters = counters{}
	start = time.Now()
	for i := 1; i <= 2; i++ {
		e, err := sub.Next(ctx)
		check(err)
		if int(e.Seq) != i {
			panic("bad sequence")
		}
	}
	stats["two_events_ns"] = time.Since(start).Nanoseconds()
	stats["two_events"] = log.counters
	check(sub.Close())
	return id, child, stats
}

func run(name string, turns int, withTool bool, excerpt int) {
	dir, err := os.MkdirTemp("", "z-scale-")
	check(err)
	defer os.RemoveAll(dir)
	rt, h, m, l := setup(dir, withTool, excerpt)
	defer rt.Close(ctx)
	var id ports.SessionID
	var child api.AgentHandle
	var ns int64
	l.counters = counters{}
	for n := 1; n <= turns; n++ {
		start := time.Now()
		r, err := h.Inject(ctx, ports.CommandID(fmt.Sprintf("q%d", n)), ports.InboxEntry{Text: strings.Repeat("x", 1024)})
		check(err)
		if r.Status != ports.Completed {
			panic("unexpected status")
		}
		elapsed := time.Since(start).Nanoseconds()
		ns += elapsed
		if n != turns && (withTool || n != 8 && n != 16 && n != 32 && n != 64) {
			continue
		}
		initial := l.counters
		l.counters = counters{}
		start = time.Now()
		v, err := rt.Replay(ctx, tenant, root)
		check(err)
		replay := time.Since(start)
		if v.ChargedTokens != int64(m.usage) || v.CostMicros != 0 || len(v.Receipts) != n || v.Status != ports.Completed {
			panic("settlement or receipt mismatch")
		}
		row := map[string]any{"effects": m.effects, "charged": m.usage, "fingerprint": fingerprint(v), "replay_reads": l.counters, "case": name, "turns": n, "messages": len(v.Messages), "version": v.Context.Version,
			"calls": m.calls, "last_request": m.last, "sent_bytes": m.total, "jsonl_bytes": l.size(root),
			"inject_ns": ns, "last_inject_ns": elapsed, "inject_reads": initial, "replay_ns": replay.Nanoseconds()}
		if !withTool {
			id, child, row["branch8"] = branch(rt, child, l, id)
		}
		check(json.NewEncoder(os.Stdout).Encode(row))
		l.counters = initial
	}
}
func main() {
	run("conversation", 96, false, 0)
	run("tools", 12, true, 0)
	run("tools_excerpt128", 12, true, 128)
}
