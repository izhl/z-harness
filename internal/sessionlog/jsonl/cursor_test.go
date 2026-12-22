//go:build linux || darwin

package jsonl

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/izhl/z-harness/api/ports"
)

func TestCursorInvalidation(t *testing.T) {
	for _, mode := range []string{"key", "file", "cancel", "resume"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			s := newStore(t, t.TempDir())
			w := create(t, s).(*writer)
			var c Cursor
			page, err := s.ReadPage(ctx, w, &c, 1, 2)
			must(t, err)
			if len(page) != 1 || page[0].Seq != 2 {
				t.Fatal("batch prefix")
			}
			_, err = w.Append(ctx, 2, w.Epoch(), ports.SessionEvent{Type: "turn/started"})
			must(t, err)
			old := c
			switch mode {
			case "key":
				must(t, os.WriteFile(w.paths.key, make([]byte, 32), 0600))
			case "file":
				must(t, replace(w.paths.log, read(t, w.paths.log)))
			case "cancel":
				interrupted, cancel := context.WithCancel(ctx)
				defer cancel()
				s.ObserveRead = func(ports.SessionID, string, int64, ports.EventSeq) { cancel() }
				events, err := s.ReadPage(interrupted, w, &c, 2, 3)
				if !errors.Is(err, context.Canceled) || events != nil || c != old {
					t.Fatal("interruption", err)
				}
				s.ObserveRead = nil
				events, err = s.ReadPage(ctx, w, &c, 2, 3)
				if err != nil || len(events) != 1 || events[0].Seq != 3 {
					t.Fatal("retry", err)
				}
				return
			case "resume":
				must(t, w.Close(ctx))
				// 恢复必须截掉未提交尾部，旧游标不能跨租约重用。
				log := read(t, w.paths.log)
				must(t, os.WriteFile(w.paths.log, append(log, '{'), 0600))
				next, view, err := s.AcquireForResume(ctx, "t", "s", "next", time.Minute)
				must(t, err)
				defer next.Close(ctx)
				if len(read(t, w.paths.log)) != len(log) || next.LastSeq() != 3 || next.Epoch() <= w.Epoch() {
					t.Fatal("wrong recovered tail")
				}
				if _, err := s.ReadPage(ctx, next, &c, 2, 3); !errors.Is(err, ports.ErrInvalidCursor) {
					t.Fatal("stale cursor", err)
				}
				rd, err := view.OpenRead(ctx, "t", "s")
				must(t, err)
				b, err := rd.ReadBatches(ctx, 2, 1)
				must(t, err)
				must(t, rd.Close(ctx))
				if len(b) != 1 || b[0].LastSeq != 3 {
					t.Fatal("wrong snapshot")
				}
				_, err = next.Append(ctx, 3, next.Epoch(), ports.SessionEvent{Type: "session/lease-acquired"})
				must(t, err)
				if _, err := view.OpenRead(ctx, "t", "s"); !errors.Is(err, ports.ErrSeqConflict) {
					t.Fatal("stale snapshot", err)
				}
			}
			if err := c.Check(ctx); err == nil {
				t.Fatal("invalidated page accepted")
			}
			if events, err := s.ReadPage(ctx, w, &c, 2, 3); err == nil || events != nil || c != old {
				t.Fatal("invalidated cursor advanced", err)
			}
		})
	}
}
