package jsonl

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"

	"github.com/izhl/z-harness/api/ports"
)

func (w *writer) checkpoint(name string) {
	if fn := w.store.CreationCheckpoint; fn != nil {
		fn(name)
	}
}

// 创建意图放在私有密钥目录。随机密钥标识本次创建，认证范围含 B11 的命令、父批尾和种子。
// 写者和当前时间可因重启改变，不属于创建身份。
func (w *writer) intentMAC(key []byte, events []ports.SessionEvent) ([]byte, error) {
	mac := hmac.New(sha256.New, key)
	err := json.NewEncoder(mac).Encode([]any{"creation/v1", w.tenant, w.id, events})
	return mac.Sum(nil), err
}

func present(path string) bool {
	_, err := os.Lstat(path)
	return !errors.Is(err, os.ErrNotExist)
}

func (w *writer) prepareKey(p files, events []ports.SessionEvent) error {
	intent := p.key + ".intent"
	if !present(intent) {
		if present(p.epoch) {
			return ports.ErrCorrupt
		}
		if present(p.key) {
			return ports.ErrKeyUnavailable
		}
		key := make([]byte, keySize)
		defer clear(key)
		rand.Read(key)
		tag, err := w.intentMAC(key, events)
		if err != nil {
			return err
		}
		w.checkpoint("before-intent")
		record := append(key, tag...)
		defer clear(record)
		if err = replace(intent, record); err != nil {
			return err
		}
		w.checkpoint("intent")
	}
	record, err := readSmall(intent, keySize+sha256.Size)
	if err != nil {
		return err
	}
	defer clear(record)
	key := record[:keySize]
	tag, err := w.intentMAC(key, events)
	if err != nil {
		return err
	}
	if !hmac.Equal(tag, record[keySize:]) {
		return errors.Join(ports.ErrCommandConflict, ports.ErrCorrupt)
	}
	if present(p.key) {
		old, err := readSmall(p.key, keySize)
		defer clear(old)
		if err != nil || !hmac.Equal(key, old) {
			return ports.ErrKeyUnavailable
		}
	} else {
		if present(p.epoch) {
			return ports.ErrKeyUnavailable
		}
		if err = replace(p.key, key); err != nil {
			return err
		}
	}
	return nil
}

func (w *writer) stage(ctx context.Context, p files, events []ports.SessionEvent) error {
	if err := w.prepareKey(p, events); err != nil {
		return err
	}
	w.checkpoint("key")
	var err error
	w.aead, err = p.loadKey()
	if err != nil {
		return err
	}
	if present(p.epoch) {
		if epoch, err := w.readEpoch(p.epoch, 1); err != nil || epoch != 1 {
			return ports.ErrCorrupt
		}
	} else if err := w.writeEpoch(p.epoch, 1); err != nil {
		return err
	}
	w.checkpoint("epoch")
	data, err := w.encode(ctx, w.owner, w.store.now(), ports.AtomicCommit{Epoch: 1, Events: events})
	if err != nil {
		return err
	}
	if err = replace(p.log+".pending", data); err != nil {
		return err
	}
	w.checkpoint("initial")
	return nil
}

// 首批同步后，暂存日志本身也是可验证的创建意图。发布只做一次同目录 rename。
// 因而一旦发布，即使随后日志被删除，也不会把遗留密钥和代次当成尚未发布。
func (w *writer) create(ctx context.Context, p files, events []ports.SessionEvent) error {
	if err := w.reserve(ctx, events); err != nil {
		return err
	}
	stage, intent := p.log+".pending", p.key+".intent"
	if !present(stage) {
		if err := w.stage(ctx, p, events); err != nil {
			return err
		}
	}
	if err := w.verifyStage(ctx, p, events); err != nil {
		return err
	}
	if present(intent) {
		if err := w.prepareKey(p, events); err != nil {
			return err
		}
		if err := os.Remove(intent); err != nil {
			return err
		}
		if err := syncDir(filepath.Dir(intent)); err != nil {
			return err
		}
	}
	w.checkpoint("before-publish")
	if err := ctx.Err(); err != nil {
		return err
	}
	if present(p.log) {
		return ports.ErrAlreadyExists
	}
	if err := os.Rename(stage, p.log); err != nil {
		return err
	}
	w.checkpoint("published")
	if err := syncDir(filepath.Dir(p.log)); err != nil {
		return err
	}
	w.checkpoint("synced")
	var err error
	w.file, err = privateFile(p.log, os.O_WRONLY|os.O_APPEND)
	return err
}

func (w *writer) verifyStage(ctx context.Context, p files, events []ports.SessionEvent) error {
	var err error
	if w.aead, err = p.loadKey(); err != nil {
		return err
	}
	if epoch, err := w.readEpoch(p.epoch, 1); err != nil || epoch != 1 {
		return ports.ErrCorrupt
	}
	f, err := privateFile(p.log+".pending", os.O_RDONLY)
	if err != nil {
		return err
	}
	defer f.Close()
	snap, err := w.scan(ctx, io.TeeReader(f, w.history), true)
	if err != nil {
		return err
	}
	info, err := f.Stat()
	if err != nil {
		return err
	}
	w.store.observe(w.id, "initial", info.Size(), snap.seq)
	if info.Size() != snap.end || len(snap.batches) != 1 || snap.epoch != 1 || int(snap.seq) != len(events) {
		return ports.ErrCorrupt
	}
	for i, e := range snap.batches[0].Events {
		payload, err := json.Marshal(events[i].Payload)
		if err != nil || e.Type != events[i].Type || !bytes.Equal(e.Payload, payload) {
			return ports.ErrCommandConflict
		}
	}
	w.seq, w.end, w.epoch = snap.seq, snap.end, snap.epoch
	return nil
}
