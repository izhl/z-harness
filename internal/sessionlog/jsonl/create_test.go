package jsonl

import (
	"bytes"
	"context"
	"errors"
	"os"
	"testing"
)

// 发布前若暂存材料或意图不匹配，保留现场。发布后日志丢失不得重建。
func TestCreationEvidence(t *testing.T) {
	for _, change := range []string{"key", "epoch", "pending", "intent", "identity", "published"} {
		t.Run(change, func(t *testing.T) {
			dir := t.TempDir()
			s := newStore(t, dir)
			h := testHeader()
			if change == "published" {
				must(t, create(t, s).Close(t.Context()))
			} else {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				s.CreationCheckpoint = func(point string) {
					if point == "before-publish" || change == "intent" && point == "epoch" {
						cancel()
					}
				}
				if _, err := s.Create(ctx, h); !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
			}
			if change == "published" {
				p, err := s.paths(h.TenantID, h.SessionID, false)
				must(t, err)
				must(t, os.Remove(p.log))
			}
			p, err := s.paths(h.TenantID, h.SessionID, true)
			must(t, err)
			path := map[string]string{"key": p.key, "epoch": p.epoch, "pending": p.log + ".pending", "intent": p.key + ".intent", "identity": p.log + ".pending", "published": p.key}[change]
			want := read(t, path)
			switch change {
			case "published":
			case "identity":
				h.Events[0].Payload = []byte(`{"secret":"other"}`)
			default:
				want[0] ^= 1
				must(t, os.WriteFile(path, want, 0600))
			}
			for range 2 {
				if _, err := newStore(t, dir).Create(t.Context(), h); err == nil {
					t.Fatal("unverified material reused")
				}
				if !bytes.Equal(read(t, path), want) || present(p.log) {
					t.Fatal("unverified material overwritten")
				}
			}
		})
	}
}
