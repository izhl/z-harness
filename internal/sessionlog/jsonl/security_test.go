//go:build linux || darwin

package jsonl

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/izhl/z-harness/api/ports"
)

func TestPrivateEncryptedStorage(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	s := newStore(t, dir)
	if _, err := New(s.data, filepath.Join(s.data, "keys")); err == nil {
		t.Fatal("nested keys allowed")
	}
	for _, badID := range []ports.SessionID{"", "..", "../other", "/tmp/x", `a\b`} {
		h := testHeader()
		h.SessionID = badID
		if _, err := s.Create(ctx, h); !errors.Is(err, os.ErrInvalid) {
			t.Fatalf("accepted unsafe id %q", badID)
		}
	}
	w := create(t, s)
	must(t, w.Close(ctx))
	p, err := s.paths("t", "s", false)
	must(t, err)
	for _, root := range []string{s.data, s.keys} {
		must(t, filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
			if err != nil {
				return err
			}
			want := os.FileMode(0600)
			if info.IsDir() {
				want = 0700
			}
			if info.Mode().Perm() != want {
				t.Errorf("%s: %v", path, info.Mode())
			}
			return nil
		}))
	}
	log := read(t, p.log)
	for _, sensitive := range []string{"session/created", "private", "secret", "worker"} {
		if bytes.Contains(log, []byte(sensitive)) {
			t.Fatalf("plaintext in log: %s", sensitive)
		}
	}
	key := read(t, p.key)
	must(t, os.Chmod(p.key, 0644))
	if _, err := s.OpenRead(ctx, "t", "s"); !errors.Is(err, ports.ErrKeyUnavailable) {
		t.Fatalf("insecure key: %v", err)
	}
	must(t, os.Chmod(p.key, 0600))
	key[0] ^= 1
	must(t, os.WriteFile(p.key, key, 0600))
	if _, err := s.OpenRead(ctx, "t", "s"); !errors.Is(err, ports.ErrCorrupt) {
		t.Fatalf("wrong key: %v", err)
	}
	must(t, os.Remove(p.key))
	if _, err := s.OpenRead(ctx, "t", "s"); !errors.Is(err, ports.ErrKeyUnavailable) {
		t.Fatal(err)
	}
	if _, err := s.AcquireWrite(ctx, "t", "s", "new", time.Minute); !errors.Is(err, ports.ErrKeyUnavailable) {
		t.Fatal(err)
	}
	if _, err := s.Create(ctx, testHeader()); !errors.Is(err, ports.ErrAlreadyExists) {
		t.Fatal(err)
	}
	if _, err := os.Stat(p.key); !errors.Is(err, os.ErrNotExist) || !bytes.Equal(log, read(t, p.log)) {
		t.Fatal("key recreated or history modified")
	}
}

func TestTenantBinding(t *testing.T) {
	ctx := t.Context()
	s := newStore(t, t.TempDir())
	first := create(t, s)
	must(t, first.Close(ctx))
	h := testHeader()
	h.TenantID = "other"
	other, err := s.Create(ctx, h)
	must(t, err)
	must(t, other.Close(ctx))
	source, err := s.paths("t", "s", false)
	must(t, err)
	dest, err := s.paths("other", "s", false)
	must(t, err)
	for from, to := range map[string]string{source.key: dest.key, source.epoch: dest.epoch, source.log: dest.log} {
		must(t, os.WriteFile(to, read(t, from), 0600))
	}
	if _, err := s.OpenRead(ctx, "other", "s"); !errors.Is(err, ports.ErrCorrupt) {
		t.Fatalf("accepted data from another tenant: %v", err)
	}
}

func TestWriterStopsAfterStorageChange(t *testing.T) {
	for _, change := range []string{"key", "epoch", "log"} {
		t.Run(change, func(t *testing.T) {
			s := newStore(t, t.TempDir())
			w := create(t, s)
			p, err := s.paths("t", "s", false)
			must(t, err)
			want := ports.ErrCorrupt
			switch change {
			case "key":
				must(t, os.Remove(p.key))
				want = ports.ErrKeyUnavailable
			case "epoch":
				must(t, w.(*writer).writeEpoch(p.epoch, w.Epoch()+1))
				want = ports.ErrStaleEpoch
			case "log":
				must(t, os.Truncate(p.log, 5))
			}
			log := read(t, p.log)
			if _, err := w.Append(t.Context(), w.LastSeq(), w.Epoch(), testHeader().Events...); !errors.Is(err, want) {
				t.Fatalf("changed storage accepted: %v", err)
			}
			if !bytes.Equal(read(t, p.log), log) || !errors.Is(w.Renew(t.Context()), ports.ErrClosed) {
				t.Fatal("writer remained active or changed the log")
			}
		})
	}
}

func TestPathAliasing(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	s := newStore(t, dir)
	must(t, os.Mkdir(s.data, 0700))
	alias := filepath.Join(dir, "alias")
	must(t, os.Symlink(s.data, alias))
	nested, err := New(s.data, filepath.Join(alias, "keys"))
	must(t, err)
	if _, err := nested.Create(ctx, testHeader()); !errors.Is(err, ports.ErrKeyUnavailable) {
		t.Fatalf("accepted hidden key directory: %v", err)
	}
	w := create(t, s)
	must(t, w.Close(ctx))
	p, err := s.paths("t", "s", false)
	must(t, err)
	outside := filepath.Join(dir, "other")
	must(t, os.Rename(p.log, outside))
	must(t, os.Symlink(outside, p.log))
	if _, err := s.OpenRead(ctx, "t", "s"); !errors.Is(err, errPrivate) {
		t.Fatal(err)
	}
	must(t, os.Remove(p.log))
	must(t, os.Link(outside, p.log))
	if _, err := s.AcquireWrite(ctx, "t", "s", "writer", time.Minute); !errors.Is(err, errPrivate) {
		t.Fatal(err)
	}
}

func TestRootIdentity(t *testing.T) {
	base := t.TempDir()
	a, b := filepath.Join(base, "data"), filepath.Join(base, "keys")
	must(t, os.Mkdir(a, 0700))
	must(t, os.Mkdir(b, 0700))
	must(t, separateRoots(a, b))
	via := filepath.Join(base, "alias")
	must(t, os.Symlink(base, via))
	must(t, separateRoots(a, filepath.Join(via, "keys")))
	nested := filepath.Join(via, "keys", "nested")
	must(t, os.Mkdir(nested, 0700))
	for _, pair := range [][2]string{{a, filepath.Join(via, "data")}, {nested, b}, {b, nested}, {via, a}} {
		if err := separateRoots(pair[0], pair[1]); !errors.Is(err, ports.ErrKeyUnavailable) {
			t.Fatal(pair, err)
		}
	}
}
