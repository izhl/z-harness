package jsonl

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"hash"
	"os"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/izhl/z-harness/api/ports"
)

type writer struct {
	stream
	store *Store
	paths files
	owner string
	ttl   time.Duration
	epoch ports.LeaseEpoch

	// 以下字段只在 store.mu 保护下访问。
	tail     readback
	history  hash.Hash // 已提交密文前缀，仅用于释放后排空旧订阅
	chain    *leaseChain
	stamp    os.FileInfo
	keyProof []byte
	file     *os.File
	end      int64
	seq      ports.EventSeq
	expires  time.Time
}

var _ ports.AtomicWriter = (*writer)(nil)

func (w *writer) Epoch() ports.LeaseEpoch { return w.epoch }

func (w *writer) LastSeq() ports.EventSeq {
	w.store.mu.Lock()
	defer w.store.mu.Unlock()
	_ = w.store.waitSync(context.Background(), w.tenant)
	return w.seq
}

func (w *writer) check(ctx context.Context) error {
	if err := w.store.waitSync(ctx, w.tenant); err != nil {
		return err
	}
	if w.file == nil {
		return ports.ErrClosed
	}
	if !w.store.now().Before(w.expires) {
		return ports.ErrLeaseExpired
	}
	return nil
}

// 在应答新提交或续租前拒绝已被替换、截断或丢失密钥的会话。
func (w *writer) validateStorage() error {
	info, err := os.Lstat(w.paths.log)
	if err != nil {
		return err
	}
	open, err := w.file.Stat()
	if err != nil || !os.SameFile(open, info) || open.Size() != w.end || !unchanged(w.stamp, open) {
		return ports.ErrCorrupt
	}
	if !private(info) || info.Mode().Perm() != 0600 {
		return errPrivate
	}
	key, err := w.paths.loadKey()
	if err != nil {
		return err
	}
	if _, err := key.Open(nil, nil, w.keyProof, w.epochAAD()); err != nil {
		return ports.ErrKeyUnavailable
	}
	st := w.stream
	st.aead = key
	epoch, err := st.readEpoch(w.paths.epoch, 1)
	if err != nil {
		return err
	}
	if epoch != w.epoch {
		return ports.ErrStaleEpoch
	}
	return nil
}

func (w *writer) Append(ctx context.Context, expected ports.EventSeq, epoch ports.LeaseEpoch, events ...ports.SessionEvent) (ports.EventSeq, error) {
	return w.Commit(ctx, ports.AtomicCommit{ExpectedSeq: expected, Epoch: epoch, Events: events})
}

func (w *writer) Commit(ctx context.Context, req ports.AtomicCommit) (ports.EventSeq, error) {
	s := w.store
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := w.check(ctx); err != nil {
		return w.seq, err
	}
	if req.Epoch != w.epoch {
		return w.seq, ports.ErrStaleEpoch
	}
	if req.ExpectedSeq != w.seq {
		return w.seq, ports.ErrSeqConflict
	}
	data, err := w.encode(ctx, w.owner, s.now(), req)
	if err != nil {
		return w.seq, err
	}
	if err := w.validateStorage(); err != nil {
		return w.seq, errors.Join(err, w.release())
	}
	if err := w.check(ctx); err != nil {
		return w.seq, err
	}
	if err := w.reserve(ctx, req.Events); err != nil {
		return w.seq, err
	}
	if w.epoch > 1 {
		// 保留命令期间也可能访问磁盘。不能用新写入的文件状态覆盖其间的外部修改信号。
		before, err := w.file.Stat()
		if err != nil || before.Size() != w.end || !unchanged(w.stamp, before) {
			return w.seq, errors.Join(ports.ErrCorrupt, err, w.release())
		}
	}
	// 进入写入阶段后必须完成同步。结果不确定时废止句柄，恢复时重新验证批尾。
	_, err = w.file.Write(data)
	if err == nil {
		// 只有其他租户能在同步期间推进。同租户保持原锁，避免广播唤醒后反复等待。
		parallel := len(s.tenants) > 1
		if parallel {
			if s.syncing == nil {
				s.syncing = make(map[ports.TenantID]chan struct{})
			}
			s.syncing[w.tenant] = make(chan struct{})
			s.mu.Unlock()
		}
		err = w.file.Sync()
		if parallel {
			s.mu.Lock()
			close(s.syncing[w.tenant])
			delete(s.syncing, w.tenant)
		}
	}
	if err != nil {
		return w.seq, errors.Join(err, w.release())
	}
	w.stamp, err = w.file.Stat()
	if err != nil {
		return w.seq, errors.Join(err, w.release())
	}
	if w.stamp.Size() != w.end+int64(len(data)) {
		return w.seq, errors.Join(ports.ErrCorrupt, w.release())
	}
	w.history.Write(data)
	w.tail.append(data, req.Events)
	w.seq += ports.EventSeq(len(req.Events))
	w.end += int64(len(data))
	if req.Release {
		return w.seq, w.handoff()
	}
	return w.seq, nil
}

func (w *writer) Flush(ctx context.Context) error {
	w.store.mu.Lock()
	defer w.store.mu.Unlock()
	if err := w.check(ctx); err != nil {
		return err
	}
	if err := w.file.Sync(); err != nil {
		return errors.Join(err, w.release())
	}
	return nil
}

func (w *writer) Renew(ctx context.Context) error {
	w.store.mu.Lock()
	defer w.store.mu.Unlock()
	if err := w.check(ctx); err != nil {
		return err
	}
	if err := w.validateStorage(); err != nil {
		return errors.Join(err, w.release())
	}
	if err := w.check(ctx); err != nil {
		return err
	}
	w.expires = w.store.now().Add(w.ttl)
	return nil
}

func (w *writer) detach() error {
	if w.file == nil {
		return nil
	}
	f := w.file
	w.file = nil
	s := w.store
	delete(s.active, w.paths.log)
	s.tenants[w.tenant]--
	if s.tenants[w.tenant] == 0 {
		delete(s.tenants, w.tenant)
	}
	return f.Close()
}

func (w *writer) release() error {
	err := w.detach()
	w.store.unlockIdle()
	return err
}

// 只有正常交还且尚在租期内的写者可供接管者核对。出错、过期或被替换时直接释放。
func (w *writer) handoff() error {
	if w.file == nil {
		return nil
	}
	if err := w.release(); err != nil {
		return err
	}
	if w.store.now().Before(w.expires) {
		last := handoff{chain: w.chain, fileProof: fileProof{info: w.stamp, epoch: w.epoch, n: w.end}}
		last.digest = [sha256.Size]byte(w.history.Sum(nil))
		s := w.store
		if len(s.handoffs) == maxHandoffs {
			s.handoffs = slices.Delete(s.handoffs, 0, 1)
		}
		s.handoffs = append(s.handoffs, last)
	}
	return nil
}

// Close 即使在调用方取消之后也会交还资源。
func (w *writer) Close(context.Context) error {
	w.store.mu.Lock()
	defer w.store.mu.Unlock()
	_ = w.store.waitSync(context.Background(), w.tenant)
	return w.handoff()
}

type reader struct {
	verify  func(context.Context) error
	mu      sync.Mutex
	batches []ports.CommittedBatch
}

func (r *reader) ReadBatches(ctx context.Context, after ports.EventSeq, maxBatches int) ([]ports.CommittedBatch, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.batches == nil {
		return nil, ports.ErrClosed
	}
	if maxBatches < 1 {
		return nil, ports.ErrInvalidCursor
	}
	i := sort.Search(len(r.batches), func(i int) bool { return r.batches[i].LastSeq > after })
	if after != 0 && (i == 0 || r.batches[i-1].LastSeq != after) {
		return nil, ports.ErrInvalidCursor
	}
	page := slices.Clone(r.batches[i : i+min(maxBatches, len(r.batches)-i)])
	for j := range page {
		page[j].Events = slices.Clone(page[j].Events)
		for k := range page[j].Events {
			e := &page[j].Events[k]
			e.Payload = bytes.Clone(e.Payload)
		}
	}
	return page, nil
}

func (r *reader) Close(context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.batches = nil
	return nil
}
