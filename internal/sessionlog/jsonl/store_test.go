//go:build linux || darwin

package jsonl

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/izhl/z-harness/api/ports"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func newStore(t *testing.T, dir string) *Store {
	t.Helper()
	s, err := New(filepath.Join(dir, "data"), filepath.Join(dir, "keys"))
	must(t, err)
	return s
}

func testHeader() ports.SessionHeader {
	return ports.SessionHeader{
		TenantID: "t", SessionID: "s", Owner: "worker", TTL: time.Minute,
		Events: []ports.SessionEvent{
			{Type: "session/created", Payload: json.RawMessage(` { "secret": "<private>" } `)},
			{Type: "session/lease-acquired", Payload: json.RawMessage(`{}`)},
		},
	}
}

func create(t *testing.T, s *Store) ports.WriteHandle {
	t.Helper()
	w, err := s.Create(t.Context(), testHeader())
	must(t, err)
	t.Cleanup(func() { must(t, w.Close(context.Background())) })
	return w
}

func openRead(t *testing.T, s *Store) ports.Reader {
	t.Helper()
	r, err := s.OpenRead(t.Context(), "t", "s")
	must(t, err)
	t.Cleanup(func() { must(t, r.Close(context.Background())) })
	return r
}

func read(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	must(t, err)
	return data
}

func TestSnapshotBatches(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	s := newStore(t, dir)
	if _, err := s.OpenRead(ctx, "t", "s"); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("missing session: %v", err)
	}
	if _, err := os.Stat(s.data); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("read created storage")
	}
	w := create(t, s)
	if _, err := s.Create(ctx, testHeader()); !errors.Is(err, ports.ErrAlreadyExists) {
		t.Fatal(err)
	}
	r := openRead(t, s)
	first, err := r.ReadBatches(ctx, 0, 1)
	must(t, err)
	if len(first) != 1 || first[0].FirstSeq != 1 || first[0].LastSeq != 2 || first[0].EventCount != 2 || first[0].BatchHash == "" {
		t.Fatal("invalid batch")
	}
	e := first[0].Events[0]
	payloadHash, err := ports.PayloadDigest(e.Payload)
	must(t, err)
	if e.Seq != 1 || e.FormatVersion != 1 || e.EventID == "" || e.TenantID != "t" || e.SessionID != "s" ||
		e.Actor.ID != "worker" || e.OccurredAt.IsZero() || e.LeaseEpoch != w.Epoch() || e.PayloadHash != payloadHash {
		t.Fatal("invalid envelope")
	}
	e.Payload[0] = 0
	first[0].Events[0].Type = "changed"
	fresh, err := r.ReadBatches(ctx, 0, 1)
	must(t, err)
	if fresh[0].Events[0].Payload[0] != '{' || fresh[0].Events[0].Type != "session/created" {
		t.Fatal("reader leaked mutable state")
	}
	for _, cursor := range []ports.EventSeq{1, 3} {
		if _, err := r.ReadBatches(ctx, cursor, 2); !errors.Is(err, ports.ErrInvalidCursor) {
			t.Fatalf("invalid cursor accepted: %d", cursor)
		}
	}
	if _, err := w.Append(ctx, 0, w.Epoch(), testHeader().Events...); !errors.Is(err, ports.ErrSeqConflict) {
		t.Fatal(err)
	}
	if _, err := w.Append(ctx, 2, w.Epoch()+1, testHeader().Events...); !errors.Is(err, ports.ErrStaleEpoch) {
		t.Fatal(err)
	}
	if _, err := w.Append(ctx, 2, w.Epoch(), ports.SessionEvent{Type: "bad", Payload: []byte("{")}); err == nil {
		t.Fatal("invalid event accepted")
	}
	if _, err := w.Append(ctx, 2, w.Epoch(), ports.SessionEvent{Type: "turn/started"}); err != nil {
		t.Fatal(err)
	}
	must(t, w.Flush(ctx))
	if next, err := r.ReadBatches(ctx, 2, 2); err != nil || len(next) != 0 {
		t.Fatal("snapshot observed later write")
	}
	seq, err := w.(ports.AtomicWriter).Commit(ctx, ports.AtomicCommit{ExpectedSeq: 3, Epoch: w.Epoch(), Events: []ports.SessionEvent{{Type: "session/lease-released"}}, Release: true})
	must(t, err)
	if seq != 4 || w.LastSeq() != seq {
		t.Fatal(seq)
	}
	if err := w.Renew(ctx); !errors.Is(err, ports.ErrClosed) {
		t.Fatal(err)
	}
	next, err := openRead(t, newStore(t, dir)).ReadBatches(ctx, 2, 10)
	must(t, err)
	if len(next) != 2 || next[1].Events[0].Type != "session/lease-released" {
		t.Fatal("unavailable committed release")
	}
}

func TestLeaseEpochFencing(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	s := newStore(t, dir)
	now := time.Now()
	s.now = func() time.Time { return now }
	w := create(t, s)
	now = now.Add(59 * time.Second)
	must(t, w.Renew(ctx))
	now = now.Add(30 * time.Second)
	if _, err := s.AcquireWrite(ctx, "t", "s", "other", time.Minute); !errors.Is(err, ports.ErrLocked) {
		t.Fatal(err)
	}
	now = now.Add(30 * time.Second)
	if err := w.Renew(ctx); !errors.Is(err, ports.ErrLeaseExpired) {
		t.Fatal(err)
	}
	next, err := s.AcquireWrite(ctx, "t", "s", "other", time.Minute)
	must(t, err)
	if next.Epoch() <= w.Epoch() || next.LastSeq() != 2 {
		t.Fatal("bad acquired handle")
	}
	must(t, w.Close(ctx))
	if _, err := w.Append(ctx, 2, w.Epoch(), testHeader().Events...); !errors.Is(err, ports.ErrClosed) {
		t.Fatal(err)
	}
	must(t, next.Close(ctx))
	// 未写入事件也不能跨重启复用代次。
	third, err := newStore(t, dir).AcquireWrite(ctx, "t", "s", "third", time.Minute)
	must(t, err)
	defer third.Close(ctx)
	if third.Epoch() <= next.Epoch() {
		t.Fatal("epoch reset")
	}
	if _, err := third.Append(ctx, 2, next.Epoch(), testHeader().Events...); !errors.Is(err, ports.ErrStaleEpoch) {
		t.Fatal(err)
	}
}

func TestConcurrentCAS(t *testing.T) {
	ctx := t.Context()
	s := newStore(t, t.TempDir())
	w := create(t, s)
	var group sync.WaitGroup
	for i := 0; i < 8; i++ {
		group.Add(1)
		go func() {
			defer group.Done()
			if _, err := w.Append(ctx, 2, w.Epoch(), testHeader().Events...); err != nil && !errors.Is(err, ports.ErrSeqConflict) {
				t.Error(err)
			}
		}()
	}
	group.Wait()
	if w.LastSeq() != 4 {
		t.Fatal(w.LastSeq())
	}
}

func TestDirectoryLock(t *testing.T) {
	ctx := t.Context()
	if dir := os.Getenv("JSONL_TEST_LOCK_DIR"); dir != "" {
		s := newStore(t, dir)
		h := testHeader()
		h.SessionID = "other"
		if _, err := s.Create(ctx, h); !errors.Is(err, ports.ErrLocked) {
			t.Fatalf("second process acquired lock: %v", err)
		}
		return
	}
	dir := t.TempDir()
	s := newStore(t, dir)
	w := create(t, s)
	h := testHeader()
	h.SessionID = "second"
	next, err := s.Create(ctx, h)
	must(t, err)
	must(t, w.Close(ctx))
	defer next.Close(ctx)
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestDirectoryLock$")
	cmd.Env = append(os.Environ(), "JSONL_TEST_LOCK_DIR="+dir)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("lock: %v %s", err, out)
	}
}

func TestTornTailAndCorruption(t *testing.T) {
	dir := t.TempDir()
	ctx := t.Context()
	s := newStore(t, dir)
	w := create(t, s)
	path := filepath.Join(s.data, "sessions", "t", "s.jsonl")
	first := read(t, path)
	_, err := w.Append(ctx, w.LastSeq(), w.Epoch(), testHeader().Events...)
	must(t, err)
	must(t, w.Close(ctx))
	all := read(t, path)
	for _, cut := range []int{len(first) + 3, len(first) + bytes.IndexByte(all[len(first):], '\n') + 1, len(all) - 1} {
		must(t, os.WriteFile(path, all[:cut], 0600))
		r := openRead(t, s)
		batches, err := r.ReadBatches(ctx, 0, 3)
		must(t, err)
		if len(batches) != 1 || len(read(t, path)) != cut {
			t.Fatal("reader accepted or modified torn batch")
		}
		recovered, err := s.AcquireWrite(ctx, "t", "s", "next", time.Minute)
		must(t, err)
		if recovered.LastSeq() != 2 || !bytes.Equal(read(t, path), first) {
			t.Fatal("writer did not repair torn batch")
		}
		must(t, recovered.Close(ctx))
	}
	for _, marker := range []string{`"count":`, `"batch_index":`, `"encrypted":"`, `"hash":"sha256:`} {
		bad := bytes.Clone(all)
		bad[bytes.Index(bad, []byte(marker))+len(marker)] ^= 1
		must(t, os.WriteFile(path, bad, 0600))
		if _, err := s.OpenRead(ctx, "t", "s"); !errors.Is(err, ports.ErrCorrupt) {
			t.Fatalf("%s: %v", marker, err)
		}
		if _, err := s.AcquireWrite(ctx, "t", "s", "next", time.Minute); !errors.Is(err, ports.ErrCorrupt) || !bytes.Equal(read(t, path), bad) {
			t.Fatalf("%s: damaged history was repaired: %v", marker, err)
		}
	}
}
