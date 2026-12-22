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
	"strconv"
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
	NS, Alloc, Builds                                                   int64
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
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	start := time.Now()
	return func() {
		m.NS += time.Since(start).Nanoseconds()
		watch(nil)
		store.ObserveRead = nil
		var mem runtime.MemStats
		runtime.ReadMemStats(&mem)
		m.Heap = int64(mem.HeapAlloc)
		m.Alloc += int64(mem.TotalAlloc - before.TotalAlloc)
	}
}

type fixture struct {
	roots                      int
	calls, effects, sent, last int
}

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

	if m.calls <= 2*m.roots && m.calls%2 == 1 {
		c := ports.ToolCall{ID: fmt.Sprintf("source-%d", m.calls), Name: "lookup", Arguments: json.RawMessage("{}")}
		return ports.ModelResponse{FinishReason: "tool_calls", ToolCalls: []ports.ToolCall{c}}, nil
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

				return strings.Repeat("测", 2000), nil
			}}}}
	if m.roots != 0 {
		cfg.Context.ExcerptBytes = 128
	} else {
		cfg.TokenBudget = 1 << 28
		cfg.MaxTokens = 8
		cfg.Window = ports.Window{MaxBytes: 1 << 20, ByteUpperBound: true}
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

// 每个来源占一位，令重复、遗漏、跨帧补查和错用其他来源均可被识别。
type coverage struct {
	ids          map[string]int
	roots        []ports.EventSeq
	mask, checks int
	recording    bool
}

func (c *coverage) authorize(_ context.Context, a ports.ContextAccess) error {
	if c.recording && a.Operation == "read" {
		index, ok := c.ids[a.ToolCallID]
		if !ok || a.SourceSessionID != id || a.SourceSeq == 0 || a.Offset != 0 || a.Limit != 6000 || c.mask&(1<<index) != 0 {
			panic("wrong source")
		}
		if c.roots[index] == 0 {
			for _, v := range c.roots {
				if v == a.SourceSeq {
					panic("duplicate root")
				}
			}
			c.roots[index] = a.SourceSeq
		} else if c.roots[index] != a.SourceSeq {
			panic("changed source")
		}
		c.mask |= 1 << index
		c.checks++
	}
	return nil
}

func main() {
	mode := os.Args[1]
	n, err := strconv.Atoi(mode[6:])
	check(err)
	growth := strings.HasPrefix(mode, "growth")
	dir, err := os.MkdirTemp("", "growth-")
	check(err)
	defer os.RemoveAll(dir)
	data := filepath.Join(dir, "data")
	store, err := jsonl.New(data, filepath.Join(dir, "keys"))
	check(err)
	var m fixture
	if !growth {
		m.roots = n
	}
	c := coverage{ids: make(map[string]int), roots: make([]ports.EventSeq, m.roots)}
	for i := range m.roots {
		c.ids[fmt.Sprintf("source-%d", i*2+1)] = i
	}
	cfg := m.config(store)
	cfg.AuthorizeContext = c.authorize
	rt, err := core.New(cfg)
	check(err)
	defer rt.Close(ctx)
	root := ports.SessionID(id)
	h, err := rt.Create(ctx, ports.CreateOptions{TenantID: tenant, SessionID: root})
	check(err)
	text := strings.Repeat("x", 1024)
	var seed, replay, release, restore meter
	stop := measure(store, &seed)
	for i := range n {
		key := fmt.Sprint("seed", i)
		if !growth {
			text = "原始约束" + key
		}
		inject(h, key, text)
	}
	if !growth {
		inject(h, "final", "原始约束final")
	}
	stop()
	stop = measure(store, &replay)
	v, err := rt.Replay(ctx, tenant, root)
	check(err)
	stop()
	calls, sent := m.calls, m.sent
	if !growth && v.Context.Version == 0 {
		panic("missing excerpts")
	}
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
	phases := []string{"active", "quiet", "busy"}
	if !growth {
		phases = []string{"active", "reconnected"}
	}
	subs := make([]ports.Subscription, len(phases))
	for i := range subs {
		subs[i], err = h.Subscribe(ctx, 0)
		check(err)
	}
	var next api.AgentHandle
	var released string
	for k, phase := range phases {
		sub := subs[k]
		if k == 1 {
			stop = measure(store, &release)
			check(h.Dispose(ctx))
			stop()
			stop = measure(store, &restore)
			next, err = rt.Resume(ctx, tenant, root)
			check(err)
			stop()
		}
		var metric, extra meter
		masks := make([]int, v.LastSeq)
		writes := 0
		got := sha256.New()
		c.recording = true
		c.checks = 0
		stop = measure(store, &metric)
		for j := ports.EventSeq(1); j <= v.LastSeq; j++ {
			if phase == "busy" && writes < n && int(j) == 2+writes*(int(v.LastSeq)-1)/n {
				// 挂起旧订阅计量，单列新写者注入。
				stop()
				other := measure(store, &extra)
				inject(next, fmt.Sprint("extra", writes), text)
				writes++
				other()
				stop = measure(store, &metric)
			}
			c.mask = 0
			ev, err := sub.Next(ctx)
			check(err)
			if ev.Seq != j || c.mask != (1<<m.roots)-1 {
				panic("sequence or source coverage")
			}
			masks[j-1] = c.mask
			check(json.NewEncoder(got).Encode(ev))
		}
		stop()
		c.recording = false
		if string(want.Sum(nil)) != string(got.Sum(nil)) {
			panic("changed event stream")
		}
		if k != 0 {
			ev, err := sub.Next(ctx)
			check(err)
			if ev.Seq != v.LastSeq+1 || ev.Type != "session/lease-released" {
				panic("missing release")
			}
			b, err := json.Marshal(ev)
			check(err)
			hash := fmt.Sprintf("%x", sha256.Sum256(b))
			if released != "" && hash != released {
				panic("changed release")
			}
			released = hash
			if _, err := sub.Next(ctx); !errors.Is(err, ports.ErrClosed) {
				panic("crossed lease")
			}
		}
		check(sub.Close())
		fi, err := os.Stat(filepath.Join(data, "sessions", tenant, id+".jsonl"))
		check(err)
		if m.calls != calls+writes {
			panic("unexpected calls")
		}
		check(json.NewEncoder(os.Stdout).Encode(map[string]any{
			"mode": mode, "turns": n, "phase": phase, "file": fi.Size(), "events": v.LastSeq, "matched": true,
			"metric": metric, "inject": seed, "replay": replay, "restore": restore, "release": release, "extra": extra,
			"writes": writes, "release_digest": released, "source_seq": c.roots, "source_masks": masks, "checks": c.checks,
			"charged": v.ChargedTokens, "cost": v.CostMicros, "sent_bytes": sent, "calls": calls, "effects": m.effects,
			"messages": len(v.Messages), "receipts": len(v.Receipts),
			"event_digest": fmt.Sprintf("%x", got.Sum(nil)), "fingerprint": fmt.Sprintf("%x", sha256.Sum256(fingerprint)),
		}))
	}
}
