// 离线合成模型。每次进程只执行一种负载，便于单独记录驻留内存。
package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/sessionlog/jsonl"
)

var ctx = context.Background()

const tenant = "demo"
const id = "test"

func check(err error) {
	if err != nil {
		panic(err)
	}
}

type meter struct {
	Bytes, Scans, Tail, Commands int64
	NS                           int64
}

func (m *meter) count(_ ports.SessionID, kind string, n int64, _ ports.EventSeq) {
	m.Bytes += n
	switch kind {
	case "scan", "resume":
		m.Scans++
	case "tail":
		m.Tail += n
	case "commands":
		m.Commands += n
	}
}

type fixture struct {
	mode                       string
	calls, effects, sent, last int
}

func (m *fixture) tools() bool { return m.mode == "lookup" || m.mode == "read" }

func (m *fixture) Prepare(_ context.Context, r ports.ModelRequest) (json.RawMessage, error) {
	// 排除上一步实际耗时对输入大小与计费的影响。
	if r.Feedback != nil {
		f := *r.Feedback
		f.ElapsedMS = 0
		r.Feedback = &f
	}
	return json.Marshal(r)
}

func (m *fixture) Send(_ context.Context, raw json.RawMessage, start func() error) (ports.ModelResponse, error) {
	check(start())
	var r ports.ModelRequest
	check(json.Unmarshal(raw, &r))
	m.calls++
	m.sent += len(raw)
	m.last = len(raw)
	if m.tools() && m.calls <= 2 {
		c := ports.ToolCall{ID: "reused", Name: "lookup", Arguments: json.RawMessage("{}")}
		if m.calls == 2 && m.mode == "read" {
			_, s, _ := strings.Cut(r.Messages[2].Content, "[ref:")
			c.Name = "context_read"
			c.Arguments = json.RawMessage(fmt.Sprintf(`{"reference":%q,"offset":4500,"limit":9}`, strings.TrimSuffix(s, "]")))
		}
		return ports.ModelResponse{FinishReason: "tool_calls", ToolCalls: []ports.ToolCall{c}}, nil
	}
	if m.tools() && m.calls == 3 && r.Messages[4].Content != "测测测" {
		panic("unexpected tool result")
	}
	return ports.ModelResponse{FinishReason: "stop", Content: "done"}, nil
}

func (m *fixture) config(log ports.SessionLog) api.Options {
	cfg := api.Options{TenantID: tenant, Subject: "owner", Model: m, Log: log,
		Policy:           func(context.Context, ports.TenantID, ports.SessionID, ports.ToolCall) error { return nil },
		AuthorizeContext: func(context.Context, ports.ContextAccess) error { return nil },
		Tools: []ports.ToolSpec{{Definition: ports.ToolDefinition{Name: "lookup", Schema: json.RawMessage(`{"type":"object","properties":{},"additionalProperties":false}`)}, Class: ports.ReadOnly, Version: "1",
			Execute: func(context.Context, json.RawMessage) (string, error) {
				m.effects++
				if m.effects == 1 {
					return strings.Repeat("测", 2000), nil
				}
				return "测测测", nil
			}}}}
	if m.tools() {
		cfg.Context = ports.ContextOptions{Tools: true, ExcerptBytes: 256}
		cfg.MaxToolResultBytes = 64
	}
	return cfg
}

func inject(h api.AgentHandle, key, text string) {
	r, err := h.Inject(ctx, ports.CommandID(key), ports.InboxEntry{Text: text})
	check(err)
	if r.Status != ports.Completed || r.Output != "done" {
		panic("turn not completed")
	}
}

// 分别核对订阅里的序号与每条事件内容，独立核验的扫描不计入订阅读量。
func catchUp(h api.AgentHandle, store *jsonl.Store, n ports.EventSeq) (meter, string) {
	var measured meter
	store.ObserveRead = measured.count
	start := time.Now()
	sub, err := h.Subscribe(ctx, 0)
	check(err)
	got := sha256.New()
	for j := ports.EventSeq(1); j <= n; j++ {
		ev, err := sub.Next(ctx)
		check(err)
		if ev.Seq != j {
			panic("wrong sequence")
		}
		check(json.NewEncoder(got).Encode(ev))
	}
	check(sub.Close())
	measured.NS = time.Since(start).Nanoseconds()
	store.ObserveRead = nil
	reader, err := store.OpenRead(ctx, tenant, id)
	check(err)
	want := sha256.New()
	for through := ports.EventSeq(0); through < n; {
		batches, err := reader.ReadBatches(ctx, through, 8)
		check(err)
		if len(batches) == 0 {
			panic("incomplete replay")
		}
		for _, b := range batches {
			for _, ev := range b.Events {
				if ev.Seq <= n {
					check(json.NewEncoder(want).Encode(ev))
				}
			}
			through = b.LastSeq
		}
	}
	check(reader.Close(ctx))
	if string(want.Sum(nil)) != string(got.Sum(nil)) {
		panic("subscription mismatch")
	}
	return measured, fmt.Sprintf("%x", got.Sum(nil))
}

func run(dir, mode string, full bool) {
	data := filepath.Join(dir, "data")
	store, err := jsonl.New(data, filepath.Join(dir, "keys"))
	check(err)
	var backend ports.SessionLog = store
	if full {
		backend = struct{ ports.SessionLog }{store}
	}
	m := fixture{mode: mode}
	rt, err := core.New(m.config(backend))
	check(err)
	h, err := rt.Create(ctx, ports.CreateOptions{TenantID: tenant, SessionID: id})
	check(err)
	if m.tools() {
		inject(h, "seed", "原始约束seed")
	}
	var write, restore meter
	for i := 1; i <= 32; i++ {
		if i > 1 && mode == "resume" {
			store.ObserveRead = restore.count
			start := time.Now()
			check(h.Dispose(ctx))
			h, err = rt.Resume(ctx, tenant, id)
			check(err)
			restore.NS += time.Since(start).Nanoseconds()
		}
		store.ObserveRead = write.count
		start := time.Now()
		inject(h, fmt.Sprintf("c%d", i), strings.Repeat("x", 1024))
		write.NS += time.Since(start).Nanoseconds()
		if i != 8 && i != 16 && i != 32 {
			continue
		}
		var replay meter
		store.ObserveRead = replay.count
		start = time.Now()
		v, err := rt.Replay(ctx, tenant, id)
		check(err)
		replay.NS = time.Since(start).Nanoseconds()
		info, err := os.Stat(filepath.Join(data, "sessions", tenant, id+".jsonl"))
		check(err)
		n := ports.EventSeq(2)
		if mode == "plain" {
			n = v.LastSeq
		}
		subscribe, proof := catchUp(h, store, n)
		digest, err := json.Marshal([]any{v.Messages, v.Context.Messages, v.Context.References, v.Context.Version, v.Receipts, v.Status, v.ChargedTokens, v.CostMicros, v.EstimatedAttempts, v.Unverified})
		check(err)
		var mem runtime.MemStats
		runtime.ReadMemStats(&mem)
		check(json.NewEncoder(os.Stdout).Encode(map[string]any{
			"mode": mode, "turns": i, "calls": m.calls, "messages": len(v.Messages), "effects": m.effects, "receipts": len(v.Receipts), "charged": v.ChargedTokens, "cost": v.CostMicros,
			"sent_bytes": m.sent, "last_request": m.last, "jsonl_bytes": info.Size(), "heap_bytes": mem.HeapAlloc,
			"fingerprint": fmt.Sprintf("%x", sha256.Sum256(digest)), "last_seq": v.LastSeq, "events": n, "event_digest": proof,
			"inject": write, "restore": restore, "replay": replay, "subscribe": subscribe,
		}))
	}
	check(rt.Close(ctx))
}

func main() {
	dir, err := os.MkdirTemp("", "reads-")
	check(err)
	defer os.RemoveAll(dir)
	run(dir, os.Args[1], len(os.Args) == 3)
}
