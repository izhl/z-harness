//go:build linux || darwin

package jsonl

import (
	"errors"
	"os"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

func TestBoundedPrefix(t *testing.T) {
	ctx := t.Context()
	s := newStore(t, t.TempDir())
	w := create(t, s)
	first := w.LastSeq()
	_, err := w.Append(ctx, first, w.Epoch(), testHeader().Events...)
	must(t, err)
	if _, err = s.OpenThrough(ctx, "t", "s", first-1); !errors.Is(err, ports.ErrInvalidCursor) {
		t.Fatal(err)
	}
	rd, err := s.OpenThrough(ctx, "t", "s", first)
	must(t, err)
	batches, err := rd.ReadBatches(ctx, 0, 8)
	must(t, err)
	must(t, rd.Close(ctx))
	if len(batches) != 1 || batches[0].LastSeq != first {
		t.Fatal(batches)
	}
}

func TestVerifiedTail(t *testing.T) {
	for _, kind := range []string{"prefix", "pending", "index", "key", "replaced-pair"} {
		t.Run(kind, func(t *testing.T) {
			ctx := t.Context()
			s := newStore(t, t.TempDir())
			w := create(t, s).(*writer)
			appendRecord := func() {
				_, err := w.Append(ctx, w.LastSeq(), w.Epoch(), ports.SessionEvent{Type: "request/envelope-recorded"}, ports.SessionEvent{Type: "request/attempt-started"})
				must(t, err)
			}
			appendRecord()
			ok, err := s.VerifyTail(ctx, w, true)
			must(t, err)
			if !ok {
				t.Fatal("no verified tail")
			}
			off := w.end
			appendRecord()
			switch kind {
			case "index":
				w.tail.start++
			case "replaced-pair":
				another := create(t, newStore(t, t.TempDir())).(*writer)
				for dst, src := range map[string]string{w.paths.key: another.paths.key, w.paths.epoch: another.paths.epoch} {
					must(t, os.WriteFile(dst, read(t, src), 0600))
				}
			case "key":
				must(t, os.Remove(w.paths.key))
			default:
				if kind == "prefix" {
					off = 0
				}
				info, err := os.Stat(w.paths.log)
				must(t, err)
				f, err := os.OpenFile(w.paths.log, os.O_WRONLY, 0)
				must(t, err)
				_, err = f.WriteAt([]byte("!"), off)
				must(t, err)
				must(t, f.Close())
				must(t, os.Chtimes(w.paths.log, info.ModTime(), info.ModTime()))
			}
			if _, err = s.VerifyTail(ctx, w, true); err == nil {
				t.Fatal("changed evidence accepted")
			}
		})
	}
}
