// 离线合成模型。每次进程只执行一种负载，便于单独记录驻留内存。
package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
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
	Bytes, Scans, Tail, Commands, Prefix, PrefixCalls, TailCalls, Pages int64
	Scanned, PageBytes, Initial, Opens, Decoded, Heap                   int64
	Ancestors                                                           map[ports.SessionID]int64
	NS                                                                  int64
}

func (m *meter) count(source ports.SessionID, kind string, n int64, _ ports.EventSeq) {
	m.Bytes += n
	switch kind {
	case "scan", "resume":
		m.Scans++
		m.Scanned += n
	case "tail":
		m.Tail += n
		m.TailCalls++
	case "prefix":
		m.Prefix += n
		if m.Ancestors == nil {
			m.Ancestors = make(map[ports.SessionID]int64)
		}
		m.Ancestors[source] += n
		m.PrefixCalls++
	case "page":
		m.Pages++
		m.PageBytes += n
	case "commands":
		m.Commands += n
	case "initial":
		m.Initial += n
	default:
		panic(kind)
	}
}

// 比较工具在两个隔离归档的同一处注入打开和解码计数。原始样本可单独执行。
var watch = func(*meter) {}

func measure(store *jsonl.Store, m *meter) func() {
	store.ObserveRead = m.count
	watch(m)
	start := time.Now()
	return func() {
		m.NS += time.Since(start).Nanoseconds()
		watch(nil)
		store.ObserveRead = nil
		var mem runtime.MemStats
		runtime.ReadMemStats(&mem)
		m.Heap = int64(mem.HeapAlloc)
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

// 扩展原始负载，统计完整订阅，并与已读快照中的每个事件核对。
func sample(mode string, n int) {
	dir, err := os.MkdirTemp("", "sample-")
	check(err)
	dir, err = filepath.Abs(dir)
	check(err)
	defer os.RemoveAll(dir)
	data := filepath.Join(dir, "data")
	store, err := jsonl.New(data, filepath.Join(dir, "keys"))
	check(err)
	m := fixture{mode: mode}
	if mode == "readReject" {
		m.mode = "read"
	}
	var backend ports.SessionLog = store
	if len(os.Args) > 2 {
		backend = struct{ ports.SessionLog }{store}
	}
	cfg := m.config(backend)
	cfg.AuthorizeControl = func(context.Context, ports.ControlCommand) error { return nil }
	if mode == "readReject" {
		cfg.Window = ports.Window{MaxBytes: 32768}
	}
	rt, err := core.New(cfg)
	check(err)
	defer rt.Close(ctx)
	root := ports.SessionID(id)
	h, err := rt.Create(ctx, ports.CreateOptions{TenantID: tenant, SessionID: root})
	check(err)
	var write, release, restore, replay meter
	stop := measure(store, &write)
	if m.tools() {
		inject(h, "seed", "原始约束seed")
	}
	for i := 1; i <= n; i++ {
		inject(h, fmt.Sprintf("c%d", i), strings.Repeat("x", 1024))
	}
	size := func(i ports.SessionID) int64 {
		fi, err := os.Stat(filepath.Join(data, "sessions", tenant, string(i)+".jsonl"))
		check(err)
		return fi.Size()
	}
	var parentBytes int64
	if mode == "fork" {
		v, err := rt.Replay(ctx, tenant, root)
		check(err)
		r, err := rt.SubmitControl(ctx, ports.ControlCommand{Kind: ports.Fork, ID: "branch", TenantID: tenant, SessionID: root, ThroughSeq: v.LastSeq})
		check(err)
		parentBytes = size(root)
		root = r.ChildSessionID
		stop()
		stop = measure(store, &restore)
		h, err = rt.Resume(ctx, tenant, root)
		check(err)
		stop()
		stop = measure(store, &write)
		for i := 1; i <= n; i++ {
			inject(h, fmt.Sprintf("b%d", i), strings.Repeat("x", 1024))
		}
	}
	if mode == "readReject" {
		r, err := h.Inject(ctx, "reject", ports.InboxEntry{Text: strings.Repeat("x", 65536)})
		if r.Status != ports.Failed || !errors.Is(err, ports.ErrModelTooLarge) {
			panic(fmt.Sprint(err, r.Status))
		}
	}
	stop()
	stop = measure(store, &replay)
	v, err := rt.Replay(ctx, tenant, root)
	check(err)
	stop()
	fingerprint, err := json.Marshal([]any{v.Messages, v.Context.Messages, v.Context.References, v.Context.Version, v.Receipts, v.Status, v.ChargedTokens, v.CostMicros, v.EstimatedAttempts, v.Unverified})
	check(err)
	reader, err := store.OpenRead(ctx, tenant, root)
	check(err)
	want := sha256.New()
	for through := ports.EventSeq(0); through < v.LastSeq; {
		batches, err := reader.ReadBatches(ctx, through, 8)
		check(err)
		if len(batches) == 0 {
			panic("incomplete replay")
		}
		for _, b := range batches {
			for _, ev := range b.Events {
				check(json.NewEncoder(want).Encode(ev))
			}
			through = b.LastSeq
		}
	}
	check(reader.Close(ctx))
	var reconnect ports.Subscription
	for _, action := range []string{"active", "released", "reconnected"} {
		if action != "active" && (mode == "fork" || mode == "readReject") {
			break
		}
		var sub ports.Subscription
		if action == "reconnected" {
			stop = measure(store, &restore)
			_, err = rt.Resume(ctx, tenant, root)
			check(err)
			stop()
			sub = reconnect
		} else {
			sub, err = h.Subscribe(ctx, 0)
			check(err)
		}
		if action == "released" {
			reconnect, err = h.Subscribe(ctx, 0)
			check(err)
			stop = measure(store, &release)
			check(h.Dispose(ctx))
			stop()
		}
		var metric meter
		stop = measure(store, &metric)
		got := sha256.New()
		for j := ports.EventSeq(1); j <= v.LastSeq; j++ {
			ev, err := sub.Next(ctx)
			check(err)
			if ev.Seq != j {
				panic("wrong sequence")
			}
			check(json.NewEncoder(got).Encode(ev))
		}
		check(sub.Close())
		stop()
		if string(want.Sum(nil)) != string(got.Sum(nil)) {
			panic("changed payload")
		}
		check(json.NewEncoder(os.Stdout).Encode(map[string]any{
			"mode": mode, "turns": n, "phase": action, "file": size(root), "parent": parentBytes, "events": v.LastSeq,
			"calls": m.calls, "messages": len(v.Messages), "metric": metric, "matched": true,
			"inject": write, "release": release, "restore": restore, "replay": replay, "charged": v.ChargedTokens, "cost": v.CostMicros,
			"effects": m.effects, "sent_bytes": m.sent, "receipts": len(v.Receipts),
			"event_digest": fmt.Sprintf("%x", got.Sum(nil)), "fingerprint": fmt.Sprintf("%x", sha256.Sum256(fingerprint)),
		}))
	}
}
func main() {
	for _, mode := range []string{"plain", "read", "readReject", "fork"} {
		if len(os.Args) == 1 || os.Args[1] == mode {
			n := 8
			if mode == "plain" {
				n = 32
			}
			sample(mode, n)
		}
	}
}
