//go:build linux || darwin

package jsonl

import (
	"errors"
	"os"
	"testing"
	"time"

	"github.com/izhl/z-harness/api/ports"
)

// 在两帧之间让接管者追加。只有独占、连续、可证的追加才允许沿用原证明。
func TestDrainAppendProof(t *testing.T) {
	for _, kind := range []string{"append", "repaired", "expired", "handoff", "overwrite", "replace", "key", "epoch"} {
		t.Run(kind, func(t *testing.T) {
			ctx := t.Context()
			s := newStore(t, t.TempDir())
			w := create(t, s).(*writer)
			must(t, w.Close(ctx))
			if kind == "repaired" {
				must(t, os.WriteFile(w.paths.log, append(read(t, w.paths.log), '{'), 0600))
			}
			acquire := func() ports.WriteHandle {
				a, err := s.AcquireWrite(ctx, "t", "s", "next", time.Minute)
				must(t, err)
				t.Cleanup(func() { must(t, a.Close(ctx)) })
				return a
			}
			next := acquire()
			var tails int
			s.ObserveRead = func(_ ports.SessionID, kind string, n int64, _ ports.EventSeq) {
				if kind == "tail" {
					if n != w.end {
						t.Fatalf("旧批尾长度 %d，实际读回 %d", w.end, n)
					}
					tails++
				}
			}
			var c Cursor
			page, err := s.ReadDrain(ctx, w, &c, 0, w.seq)
			must(t, err)
			if len(page) != 2 || tails != 1 {
				t.Fatal("未核对原批尾", tails)
			}
			saved := c
			_, err = next.Append(ctx, next.LastSeq(), next.Epoch(), ports.SessionEvent{Type: "session/lease-acquired"})
			must(t, err)
			switch kind {
			case "append":
				must(t, c.Check(ctx))
				must(t, c.Check(ctx))
				if tails != 1 || c.seq != w.seq || c.offset != w.end {
					t.Fatal("重复读回或越过旧批尾", tails)
				}
				return
			case "expired":
				s.now = func() time.Time { return time.Now().Add(time.Hour) }
			case "handoff":
				must(t, next.Close(ctx))
				acquire()
			case "overwrite":
				data := read(t, w.paths.log)
				data[0] ^= 1
				must(t, os.WriteFile(w.paths.log, data, 0600))
			case "replace":
				must(t, replace(w.paths.log, read(t, w.paths.log)))
			case "key":
				must(t, os.WriteFile(w.paths.key, append(read(t, w.paths.key), 0), 0600))
			case "epoch":
				must(t, os.WriteFile(w.paths.epoch, read(t, w.paths.epoch)[:8], 0600))
			}
			err = c.Check(ctx)
			switch kind {
			case "repaired", "expired", "handoff":
				must(t, err)
				if tails != 2 || c.seq != w.seq || c.offset != w.end {
					t.Fatal("需要重读旧批尾", tails)
				}
			default:
				if err == nil || c != saved || kind == "overwrite" && !errors.Is(err, ports.ErrCorrupt) {
					t.Fatal("文件变化未使证明失效", err)
				}
			}
		})
	}
}

// 两次接管间改变交接条件。首次完整核验之后，只有连续且同源的追加可以不再重读。
func TestDrainHandoffProof(t *testing.T) {
	for _, kind := range []string{"twice", "three", "external", "repair", "gap", "expired", "key", "rewrite", "replace", "during"} {
		t.Run(kind, func(t *testing.T) {
			ctx, dir := t.Context(), t.TempDir()
			s := newStore(t, dir)
			release := func(w *writer) {
				_, err := w.Commit(ctx, ports.AtomicCommit{Epoch: w.epoch, ExpectedSeq: w.seq,
					Release: true, Events: []ports.SessionEvent{{Type: "session/lease-released"}}})
				must(t, err)
			}
			appendOne := func(w *writer) {
				_, err := w.Append(ctx, w.seq, w.epoch, ports.SessionEvent{Type: "session/lease-acquired"})
				must(t, err)
			}
			acquire := func(store *Store) *writer {
				a, err := store.AcquireWrite(ctx, "t", "s", "next", time.Minute)
				must(t, err)
				t.Cleanup(func() { must(t, a.Close(ctx)) })
				return a.(*writer)
			}
			original := create(t, s).(*writer)
			release(original)
			store := s
			if kind == "external" {
				store = newStore(t, dir)
			}
			mid := acquire(store)
			appendOne(mid)
			if kind == "expired" {
				s.now = func() time.Time { return mid.expires }
				must(t, mid.Close(ctx))
			} else {
				release(mid)
			}
			path := original.paths.log
			switch kind {
			case "three":
				release(acquire(s))
			case "repair":
				must(t, os.WriteFile(path, append(read(t, path), '{'), 0600))
			case "gap":
				must(t, mid.writeEpoch(mid.paths.epoch, mid.epoch+1))
			case "replace":
				must(t, replace(path, read(t, path)))
			case "key", "rewrite":
				target := path
				if kind == "key" {
					target = original.paths.key
				}
				data := read(t, target)
				data[0] ^= 1
				must(t, os.WriteFile(target, data, 0600))
				if _, err := s.AcquireWrite(ctx, "t", "s", "changed", time.Minute); err == nil {
					t.Fatal("变化后仍取得写权")
				}
				data[0] ^= 1
				must(t, os.WriteFile(target, data, 0600))
			}
			next := acquire(s)
			appendOne(next)
			tails := 0
			s.ObserveRead = func(_ ports.SessionID, op string, n int64, _ ports.EventSeq) {
				if op == "tail" {
					if n != original.end {
						t.Fatal("重读超过原批尾", n)
					}
					tails++
				}
			}
			var c Cursor
			events, err := s.ReadDrain(ctx, original, &c, 0, original.seq)
			if kind == "replace" {
				if !errors.Is(err, ports.ErrCorrupt) || events != nil || c != (Cursor{}) {
					t.Fatal("替换后泄露原订阅或推进游标", err)
				}
				return
			}
			must(t, err)
			if len(events) != 3 || events[2].Type != "session/lease-released" || tails != 1 {
				t.Fatal("未核验原释放批尾", tails)
			}
			for i := 1; i <= 2; i++ {
				appendOne(next)
				if kind == "during" {
					saved := c
					data := read(t, path)
					data[0] ^= 1
					must(t, os.WriteFile(path, data, 0600))
					if err := c.Check(ctx); !errors.Is(err, ports.ErrCorrupt) || c != saved {
						t.Fatal("交付中等长改写没有失效", err)
					}
					return
				}
				must(t, c.Check(ctx))
				want := 1
				if kind != "twice" && kind != "three" {
					want += i
				}
				if tails != want || c.seq != original.seq || c.offset != original.end {
					t.Fatalf("核验次数 %d，预期 %d，游标 %d", tails, want, c.seq)
				}
			}
		})
	}
}
