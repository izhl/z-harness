// 与 growth.go 共用模型、计量器和逐帧来源断言。compare-handoff 在临时归档内替换入口。
package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/sessionlog/jsonl"
)

type handoffModel struct {
	fixture
	read, verify bool
}

// 新接管者首次注入读回父来源的一段。旧订阅仍只能看到原来的来源和原批尾。
func (m *handoffModel) Send(ctx context.Context, raw json.RawMessage, start func() error) (ports.ModelResponse, error) {
	result, err := m.fixture.Send(ctx, raw, start)
	if m.read || m.verify {
		var r ports.ModelRequest
		check(json.Unmarshal(raw, &r))
		if m.read {
			_, ref, ok := strings.Cut(r.Messages[2].Content, "[ref:")
			if !ok {
				panic("no source reference")
			}
			args := fmt.Sprintf(`{"reference":%q,"offset":4500,"limit":9}`, strings.TrimSuffix(ref, "]"))
			call := ports.ToolCall{ID: "read", Name: "context_read", Arguments: json.RawMessage(args)}
			result = ports.ModelResponse{FinishReason: "tool_calls", ToolCalls: []ports.ToolCall{call}}
		} else if r.Messages[len(r.Messages)-1].Content != "测测测" {
			panic("missing readback")
		}
		m.verify, m.read = m.read, false
	}
	return result, err
}

func fingerprint(v ports.ReplayView) string {
	b, err := json.Marshal([]any{v.Messages, v.Context.Messages, v.Context.References, v.Context.Version,
		v.Receipts, v.Status, v.ChargedTokens, v.CostMicros, v.EstimatedAttempts, v.Unverified})
	check(err)
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

// 原始文件独立读一遍作校验，不预热任何订阅。包含释放事件时也要比对完整信封。
func persisted(s *jsonl.Store, session ports.SessionID, end ports.EventSeq) string {
	r, err := s.OpenRead(ctx, tenant, session)
	check(err)
	defer r.Close(ctx)
	hash := sha256.New()
	var seq ports.EventSeq
	for seq < end {
		batches, err := r.ReadBatches(ctx, seq, 8)
		check(err)
		if len(batches) == 0 {
			panic("incomplete history")
		}
		for _, batch := range batches {
			for _, event := range batch.Events {
				if event.Seq <= end {
					check(json.NewEncoder(hash).Encode(event))
				}
			}
			seq = batch.LastSeq
		}
	}
	return fmt.Sprintf("%x", hash.Sum(nil))
}

type workload struct {
	mode            string
	n               int
	store           *jsonl.Store
	rt              api.Runtime
	parent, current api.AgentHandle
	target          ports.SessionID
	model           handoffModel
	sources         coverage
}

func (w *workload) seed() {
	w.target = id
	h, err := w.rt.Create(ctx, ports.CreateOptions{TenantID: tenant, SessionID: id})
	check(err)
	if w.model.roots > 0 {
		for i := range w.n {
			inject(h, fmt.Sprint("source", i), fmt.Sprint("原始约束", i))
		}
		v, err := w.rt.Replay(ctx, tenant, id)
		check(err)
		r, err := w.rt.SubmitControl(ctx, ports.ControlCommand{Kind: ports.Fork, ID: "branch",
			TenantID: tenant, SessionID: id, ThroughSeq: v.LastSeq})
		check(err)
		w.parent, w.target = h, r.ChildSessionID
		h, err = w.rt.Resume(ctx, tenant, w.target)
		check(err)
	}
	w.current = h
	for i := range w.n {
		inject(h, fmt.Sprint("seed", i), strings.Repeat("x", 1024))
	}
}

func (w *workload) takeover() []map[string]meter {
	var result []map[string]meter
	for i := 0; i < 2; i++ {
		var release, restore meter
		stop := measure(w.store, &release)
		check(w.current.Dispose(ctx))
		stop()
		stop = measure(w.store, &restore)
		h, err := w.rt.Resume(ctx, tenant, w.target)
		check(err)
		stop()
		w.current = h
		result = append(result, map[string]meter{"release": release, "restore": restore})
		if strings.HasPrefix(w.mode, "single") {
			break
		}
	}
	return result
}

func (w *workload) drain(sub ports.Subscription, phase string, v ports.ReplayView, expected string) map[string]any {
	c := &w.sources
	c.checks = 0
	masks := make([]int, v.LastSeq)
	hash := sha256.New()
	writes := 0
	var metric, extra, ancestor, boundary meter
	stop := measure(w.store, &metric)
	for j := ports.EventSeq(1); j <= v.LastSeq; j++ {
		if phase == "busy" && writes < w.n && int(j) == 2+writes*(int(v.LastSeq)-1)/w.n {
			stop()
			if w.parent != nil {
				stop = measure(w.store, &ancestor)
				inject(w.parent, fmt.Sprint("parent", writes), "parent only")
				stop()
				w.model.read = writes == 0
			}
			stop = measure(w.store, &extra)
			inject(w.current, fmt.Sprint("extra", writes), strings.Repeat("x", 1024))
			stop()
			writes++
			stop = measure(w.store, &metric)
		}
		c.mask, c.recording = 0, true
		ev, err := sub.Next(ctx)
		c.recording = false
		check(err)
		if ev.Seq != j || c.mask != (1<<w.model.roots)-1 {
			panic("sequence or source coverage")
		}
		masks[j-1] = c.mask
		check(json.NewEncoder(hash).Encode(ev))
	}
	stop()
	actual := fmt.Sprintf("%x", hash.Sum(nil))
	if expected != actual {
		panic("changed event stream")
	}
	var released string
	streamChecks := c.checks
	c.mask = 0
	if phase != "active" {
		stop = measure(w.store, &boundary)
		c.recording = true
		ev, err := sub.Next(ctx)
		c.recording = false
		check(err)
		check(json.NewEncoder(hash).Encode(ev))
		released = fmt.Sprintf("%x", hash.Sum(nil))
		if ev.Seq != v.LastSeq+1 || ev.Type != "session/lease-released" || c.mask != (1<<w.model.roots)-1 {
			panic("missing release")
		}
		if _, err := sub.Next(ctx); !errors.Is(err, ports.ErrClosed) {
			panic("crossed lease")
		}
		stop()
		if released != persisted(w.store, w.target, ev.Seq) {
			panic("changed release")
		}
	}
	check(sub.Close())
	state, err := w.rt.Replay(ctx, tenant, w.target)
	check(err)
	m := &w.model
	if m.read || m.verify {
		panic("readback not completed")
	}
	return map[string]any{
		"mode": w.mode, "turns": w.n, "phase": phase, "events": v.LastSeq, "writes": writes,
		"metric": metric, "extra": extra, "ancestor": ancestor, "boundary": boundary,
		"event_digest": actual, "release_digest": released, "source_seq": c.roots, "source_masks": masks, "checks": streamChecks,
		"release_mask": c.mask, "release_checks": c.checks - streamChecks,
		"charged": state.ChargedTokens, "cost": state.CostMicros, "sent_bytes": m.sent, "calls": m.calls, "effects": m.effects,
		"messages": len(state.Messages), "receipts": len(state.Receipts), "fingerprint": fingerprint(state),
	}
}

func main() {
	mode := os.Args[1]
	n, err := strconv.Atoi(mode[6:])
	check(err)
	dir, err := os.MkdirTemp("", "handoff-")
	check(err)
	defer os.RemoveAll(dir)
	store, err := jsonl.New(filepath.Join(dir, "data"), filepath.Join(dir, "keys"))
	check(err)
	w := workload{mode: mode, n: n, store: store}
	if strings.HasPrefix(mode, "branch") {
		w.model.roots = n
	}
	w.sources = coverage{ids: make(map[string]int), roots: make([]ports.EventSeq, w.model.roots)}
	for i := range w.model.roots {
		w.sources.ids[fmt.Sprintf("source-%d", i*2+1)] = i
	}
	cfg := w.model.config(store)
	cfg.Model, cfg.AuthorizeContext = &w.model, w.sources.authorize
	cfg.Context.Tools = w.model.roots > 0
	cfg.AuthorizeControl = func(context.Context, ports.ControlCommand) error { return nil }
	w.rt, err = core.New(cfg)
	check(err)
	defer w.rt.Close(ctx)
	var seed, replay meter
	stop := measure(store, &seed)
	w.seed()
	stop()
	stop = measure(store, &replay)
	v, err := w.rt.Replay(ctx, tenant, w.target)
	check(err)
	stop()
	expected := persisted(store, w.target, v.LastSeq)
	var subs [3]ports.Subscription
	for i := range subs {
		subs[i], err = w.current.Subscribe(ctx, 0)
		check(err)
	}
	var leases []map[string]meter
	for i, phase := range []string{"active", "quiet", "busy"} {
		if i == 1 {
			leases = w.takeover()
		}
		row := w.drain(subs[i], phase, v, expected)
		row["inject"], row["replay"], row["leases"] = seed, replay, leases
		check(json.NewEncoder(os.Stdout).Encode(row))
	}
}
