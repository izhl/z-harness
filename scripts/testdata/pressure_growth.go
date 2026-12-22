// 与 pressure.go 共用同一个写者模型、来源验证、释放摘要和观测点。
// 每个进程只建一次 Store 和一批会话，按子会话已有的输入条数切分。
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/sessionlog/jsonl"
)

type segment struct {
	run
	History, Add, Rotate int
}

// 同一代的旧订阅还要逐帧复核前几代已读回的父结果片段。
var priorReads int

func (c *coverage) verifyFragment(a ports.ContextAccess) error {
	if a.SourceSessionID != c.parent || a.ToolCallID != "source-1" || a.Offset != 4500 || a.Limit != 9 ||
		a.SourceSeq == 0 || a.SourceSeq != c.roots[0] {
		panic("changed fragment")
	}
	c.fragments++
	return nil
}

type continued struct {
	*lane
	last  ports.EventSeq
	state string
}

// replay 后再订阅，既检查上阶段的终态，也检查原释放边界之前的所有信封。
func (c *continued) attach(store *jsonl.Store, s segment) {
	w := &c.w
	v, err := w.rt.Replay(ctx, w.rtTenant, w.target)
	check(err)
	if v.LastSeq != c.last || fingerprint(v) != c.state ||
		persistedTenant(w.rtTenant, store, w.target, c.seq+1) != c.expected {
		panic("history changed")
	}
	c.seq = v.LastSeq
	for i := range c.subs {
		c.subs[i], err = w.current.Subscribe(ctx, 0)
		check(err)
	}
	if len(c.subs) != s.Readers {
		panic("reader count")
	}
}

func (s segment) measure(store *jsonl.Store, group []continued, stage int) map[string]any {
	if s.Mode == "branch16" {
		priorReads = stage
	}
	var total, tail, calls atomic.Int64
	store.ObserveRead = func(_ ports.SessionID, kind string, n int64, _ ports.EventSeq) {
		total.Add(n)
		if kind == "tail" {
			tail.Add(n)
			calls.Add(1)
		}
	}
	lanes := make([]*continued, s.Size)
	order := make([]int, s.Size)
	for i := range lanes {
		j := (i + s.Rotate) % s.Size
		order[i], lanes[i] = j, &group[j]
		if stage == 0 {
			lanes[i].lane = initLane(store, s.Mode, j, s.Readers, s.Variant, nil)
		} else {
			lanes[i].attach(store, s)
		}
	}
	var hand []int64
	acquire := func(l *continued) {
		t := time.Now()
		resume(&l.w)
		hand = append(hand, time.Since(t).Nanoseconds())
	}
	for range 2 {
		for _, l := range lanes {
			check(l.w.current.Dispose(ctx))
			if s.Schedule == "paired" {
				acquire(l)
			}
		}
		if s.Schedule == "batch" {
			for _, l := range lanes {
				acquire(l)
			}
		}
	}
	var wg, ready sync.WaitGroup
	start := make(chan struct{})
	var begin time.Time
	seq := int(lanes[0].seq) + 1
	next, write := make([][]point, s.Size*s.Readers), make([][]point, s.Size)
	for i, l := range lanes {
		w := &l.w
		if int(l.seq)+1 != seq {
			panic("mismatched history")
		}
		l.expected = persistedTenant(w.rtTenant, store, w.target, l.seq+1)
		ready.Add(1 + s.Readers)
		write[i] = make([]point, s.Add)
		wg.Go(func() {
			ready.Done()
			<-start
			for j := range s.Add {
				t := time.Now()
				key := fmt.Sprint(s.History + j)
				if w.parent != nil {
					inject(w.parent, "parent"+key, "parent only")
					w.model.read = j == 0
				}
				inject(w.current, "extra"+key, strings.Repeat("x", 1024))
				write[i][j] = point{t.Sub(begin).Nanoseconds(), time.Since(t).Nanoseconds()}
			}
		})
		for j, sub := range l.subs {
			k := i*s.Readers + j
			next[k] = make([]point, seq)
			wg.Go(func() {
				ready.Done()
				l.consume(sub, next[k], false, start, &begin)
			})
		}
	}
	ready.Wait()
	setup := store.Measurements()
	tail.Store(0)
	calls.Store(0)
	begin = time.Now()
	close(start)
	active := sample(store)
	wg.Wait()
	wall := time.Since(begin).Nanoseconds()
	locks := store.Measurements()
	tailBytes, tailCalls := tail.Load(), calls.Load()
	var final, release, parent []string
	var charged, last []int64
	for _, l := range lanes {
		w := &l.w
		v, err := w.rt.Replay(ctx, w.rtTenant, w.target)
		check(err)
		count := s.History + s.Add
		if w.parent != nil {
			p, err := w.rt.Replay(ctx, w.rtTenant, id)
			check(err)
			if len(p.Receipts) != w.model.roots+count-4 || w.model.effects != w.model.roots {
				panic("parent changed")
			}
			parent = append(parent, fingerprint(p))
			count++
		}
		if len(v.Receipts) != count || w.model.read || w.model.verify || v.ChargedTokens <= 0 || v.LastSeq <= l.seq+1 {
			panic("incomplete writer")
		}
		l.last, l.state = v.LastSeq, fingerprint(v)
		final = append(final, l.state)
		release = append(release, l.expected)
		charged = append(charged, int64(v.ChargedTokens))
		last = append(last, int64(l.last))
	}
	return map[string]any{"case": s, "order": order, "round": stage, "release_seq": seq,
		"next": next, "write": write, "resume": hand, "setup": setup, "locks": locks, "wall_ns": wall,
		"checks": len(next) * seq * lanes[0].w.model.roots, "fragment_checks": len(next) * seq * priorReads,
		"final": final, "charged": charged, "last": last,
		"release": release, "parent": parent, "tail_bytes": tailBytes, "tail_calls": tailCalls,
		"total_read": total.Load(), "active": active, "retained": store.ProofCount()}
}

func main() {
	dir, err := os.MkdirTemp("", "pressure-growth-")
	check(err)
	defer os.RemoveAll(dir)
	store, err := jsonl.New(filepath.Join(dir, "data"), filepath.Join(dir, "keys"))
	check(err)
	var segments []segment
	check(json.Unmarshal([]byte(os.Args[2]), &segments))
	group := make([]continued, segments[0].Size)
	out := json.NewEncoder(os.Stdout)
	start := time.Now()
	for i, s := range segments {
		t := time.Now()
		row := s.measure(store, group, i)
		row["batch_ns"] = time.Since(t).Nanoseconds()
		row["time_ns"] = time.Since(start).Nanoseconds()
		row["resources"] = sample(store)
		check(out.Encode(row))
	}
	for _, l := range group {
		check(l.w.rt.Close(ctx))
	}
	runtime.GC()
	check(out.Encode(map[string]any{"drained": sample(store), "elapsed_ns": time.Since(start).Nanoseconds()}))
}
