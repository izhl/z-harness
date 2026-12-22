// 复用候选自带的离线模型。每个订阅独占一个消费者，每个会话独占一个写者。
package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/sessionlog/jsonl"
)

type accessKey struct{}
type lane struct {
	w        workload
	seq      ports.EventSeq
	expected string
	subs     []ports.Subscription
}

// point 保存相对起点和耗时。慢消费者的人为等待只计入进度和总体墙钟。
type point [2]int64

func initLane(store *jsonl.Store, mode string, index, readers int, variant string, shared api.Runtime) *lane {
	n, err := strconv.Atoi(mode[6:])
	check(err)
	l := new(lane)
	w := &l.w
	w.mode, w.n, w.rtTenant, w.store = mode, n, ports.TenantID(fmt.Sprintf("scope%d", index)), store
	if variant == "tenant" || variant == "runtime" {
		w.rtTenant = "scope"
		w.prefix = fmt.Sprintf("l%d-", index)
	}
	if strings.HasPrefix(mode, "branch") {
		w.model.roots = n
	}
	cfg := w.model.config(store)
	cfg.TenantID, cfg.Model = w.rtTenant, &w.model
	cfg.Context.Tools = w.model.roots > 0
	cfg.AuthorizeControl = func(context.Context, ports.ControlCommand) error { return nil }
	cfg.AuthorizeContext = func(c context.Context, a ports.ContextAccess) error {
		if cov, ok := c.Value(accessKey{}).(*coverage); ok {
			return cov.authorize(c, a)
		}
		return nil
	}
	w.rt = shared
	if shared == nil {
		w.rt, err = core.New(cfg)
		check(err)
	}
	w.seed()
	view, err := w.rt.Replay(ctx, w.rtTenant, w.target)
	check(err)
	l.seq = view.LastSeq
	for range readers {
		s, err := w.current.Subscribe(ctx, 0)
		check(err)
		l.subs = append(l.subs, s)
	}
	return l
}

func resume(w *workload) {
	h, err := w.rt.Resume(ctx, w.rtTenant, w.target)
	check(err)
	w.current = h
}
func (l *lane) write(round int) {
	w := &l.w
	if w.parent != nil {
		inject(w.parent, fmt.Sprint(w.prefix, "parent", round), "parent only")
		w.model.read = round == 0
	}
	inject(w.current, fmt.Sprint(w.prefix, "extra", round), strings.Repeat("x", 1024))
}
func (l *lane) consume(sub ports.Subscription, timings []point, slow bool, start <-chan struct{}, begin *time.Time) {
	w := &l.w
	c := coverage{parent: ports.SessionID(w.prefix + id), recording: true, ids: make(map[string]int), roots: make([]ports.EventSeq, w.model.roots)}
	for i := range w.model.roots {
		c.ids[fmt.Sprintf("source-%d", i*2+1)] = i
	}
	readCtx := context.WithValue(ctx, accessKey{}, &c)
	hash := sha256.New()
	enc := json.NewEncoder(hash)
	<-start
	for i := range timings {
		if slow && i%8 == 0 {
			time.Sleep(2 * time.Millisecond)
		}
		c.mask = 0
		before := time.Now()
		e, err := sub.Next(readCtx)
		timings[i] = point{before.Sub(*begin).Nanoseconds(), time.Since(before).Nanoseconds()}
		check(err)
		if int(e.Seq) != i+1 || c.mask != (1<<w.model.roots)-1 || e.SessionID != w.target || e.TenantID != w.rtTenant {
			panic("sequence or source")
		}
		check(enc.Encode(e))
		if i == int(l.seq) && e.Type != "session/lease-released" {
			panic("boundary")
		}
	}
	if c.checks != len(timings)*w.model.roots || fmt.Sprintf("%x", hash.Sum(nil)) != l.expected {
		panic("digest")
	}
	if _, err := sub.Next(readCtx); !errors.Is(err, ports.ErrClosed) {
		panic("crossed release")
	}
	check(sub.Close())
}

// 同一 Runtime 多写者档用无状态模型，避免将模型的共享计数锁误计为日志等待。
type fixedModel struct{ fixture }

func (*fixedModel) Send(_ context.Context, _ json.RawMessage, start func() error) (ports.ModelResponse, error) {
	return ports.ModelResponse{FinishReason: "stop", Content: "done"}, start()
}

type run struct {
	Mode, Schedule, Variant string
	Size, Readers           int
}

func (r run) batch(store *jsonl.Store, round int) map[string]any {
	var tail, calls, total atomic.Int64
	store.ObserveRead = func(_ ports.SessionID, kind string, n int64, _ ports.EventSeq) {
		total.Add(n)
		if kind == "tail" {
			tail.Add(n)
			calls.Add(1)
		}
	}
	var common api.Runtime
	if r.Variant == "runtime" {
		m := new(fixedModel)
		cfg := m.config(store)
		cfg.TenantID, cfg.Model = "scope", m
		var err error
		common, err = core.New(cfg)
		check(err)
		defer func() { check(common.Close(ctx)) }()
	}
	lanes := make([]*lane, r.Size)
	for i := range lanes {
		lanes[i] = initLane(store, r.Mode, (i+round)%r.Size, r.Readers, r.Variant, common)
		if common == nil {
			defer func() { check(lanes[i].w.rt.Close(ctx)) }()
		}
	}
	var hand []int64
	acquire := func(l *lane) {
		begin := time.Now()
		resume(&l.w)
		hand = append(hand, time.Since(begin).Nanoseconds())
	}
	for i := range 2 {
		for _, l := range lanes {
			if r.Variant == "middle" && i == 1 {
				inject(l.w.current, "middle", "new turn")
			}
			check(l.w.current.Dispose(ctx))
			if r.Schedule == "paired" {
				acquire(l)
			}
		}
		if r.Schedule == "batch" {
			for _, l := range lanes {
				acquire(l)
			}
		}
	}
	for _, l := range lanes {
		l.expected = persistedTenant(l.w.rtTenant, store, l.w.target, l.seq+1)
	}
	var wg, ready sync.WaitGroup
	start := make(chan struct{})
	seq, n := int(lanes[0].seq)+1, lanes[0].w.n
	next, write := make([][]point, r.Size*r.Readers), make([][]point, r.Size)
	var begin time.Time
	for i, l := range lanes {
		ready.Add(1 + r.Readers)
		write[i] = make([]point, n)
		wg.Go(func() {
			ready.Done()
			<-start
			for j := range n {
				t := time.Now()
				l.write(j)
				write[i][j] = point{t.Sub(begin).Nanoseconds(), time.Since(t).Nanoseconds()}
			}
		})
		for j, sub := range l.subs {
			k := i*r.Readers + j
			next[k] = make([]point, seq)
			wg.Go(func() {
				ready.Done()
				l.consume(sub, next[k], r.Variant == "slow" && j == 0, start, &begin)
			})
		}
	}
	ready.Wait()
	tail.Store(0)
	calls.Store(0)
	setup := store.Measurements()
	begin = time.Now()
	close(start)
	wg.Wait()
	elapsed := time.Since(begin).Nanoseconds()
	locks := store.Measurements()
	tailBytes, tailCalls := tail.Load(), calls.Load()
	var fingerprints []string
	var charges []int64
	var digests []string
	for _, l := range lanes {
		v, err := l.w.rt.Replay(ctx, l.w.rtTenant, l.w.target)
		check(err)
		count := 2 * n
		if l.w.parent != nil {
			count++
		}
		if r.Variant == "middle" {
			count++
		}
		if len(v.Receipts) != count || l.w.model.read || l.w.model.verify || v.ChargedTokens <= 0 {
			panic("incomplete writer")
		}
		fingerprints = append(fingerprints, fingerprint(v))
		charges = append(charges, int64(v.ChargedTokens))
		digests = append(digests, l.expected)
	}
	return map[string]any{"case": r, "round": round, "wall_ns": elapsed, "locks": locks, "setup": setup, "next": next, "write": write, "resume": hand,
		"tail_bytes": tailBytes, "tail_calls": tailCalls, "total_read": total.Load(), "checks": len(next) * seq * lanes[0].w.model.roots,
		"final": fingerprints, "charged": charges, "release": digests}
}

func sample(store *jsonl.Store) map[string]any {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	var ru syscall.Rusage
	check(syscall.Getrusage(syscall.RUSAGE_SELF, &ru))
	// 只计数，避免对正在关闭或不支持 Stat 的描述符逐个查询元数据。
	fd, err := os.Open("/dev/fd")
	check(err)
	entries, err := fd.Readdirnames(-1)
	check(err)
	check(fd.Close())
	b, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(os.Getpid())).Output()
	check(err)
	rss, err := strconv.Atoi(strings.TrimSpace(string(b)))
	check(err)
	return map[string]any{"rss": rss * 1024, "peak_rss": ru.Maxrss, "heap": m.HeapAlloc, "heap_objects": m.HeapObjects,
		"allocated": m.TotalAlloc, "fd": len(entries), "goroutines": runtime.NumGoroutine(), "proofs": store.ProofCount()}
}

func main() {
	dir, err := os.MkdirTemp("", "pressure-")
	check(err)
	defer os.RemoveAll(dir)
	store, err := jsonl.New(filepath.Join(dir, "data"), filepath.Join(dir, "keys"))
	check(err)
	seconds, err := strconv.Atoi(os.Args[1])
	check(err)
	var runs []run
	check(json.Unmarshal([]byte(os.Args[2]), &runs))
	out := json.NewEncoder(os.Stdout)
	start := time.Now()
	next := time.Duration(0)
	for round := 0; ; round++ {
		t := time.Now()
		row := runs[round%len(runs)].batch(store, round)
		row["batch_ns"] = time.Since(t).Nanoseconds()
		row["time_ns"] = time.Since(start).Nanoseconds()
		row["retained"] = store.ProofCount()
		if time.Since(start) >= next {
			row["resources"] = sample(store)
			next += time.Minute
		}
		check(out.Encode(row))
		if (round+1)%len(runs) == 0 && time.Since(start) >= time.Duration(seconds)*time.Second {
			break
		}
		// 仅回收本进程合成文件，复用同一 Store，保持固定驻留规模。
		check(os.RemoveAll(filepath.Join(dir, "data")))
		check(os.RemoveAll(filepath.Join(dir, "keys")))
	}
	runtime.GC()
	check(out.Encode(map[string]any{"drained": sample(store), "elapsed_ns": time.Since(start).Nanoseconds()}))
}
